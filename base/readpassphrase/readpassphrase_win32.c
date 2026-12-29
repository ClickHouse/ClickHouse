/* Windows implementation of `readpassphrase`, whose OpenBSD original in `readpassphrase.c` is
 * built on `termios` and `/dev/tty`. Here the terminal is a console: echo is a bit in the console
 * mode rather than a `termios` flag, and there is no device to open instead of stdin - reading
 * from `CONIN$` is the nearest equivalent and is what `RPP_REQUIRE_TTY` needs. */

#include <ctype.h>
#include <errno.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>

#include <windows.h>

#include "readpassphrase.h"
#include "readpassphrase_win32.h"

int readpassphrase_prompt_needs_console_output(int input_is_console, int stderr_is_console)
{
    return input_is_console && !stderr_is_console;
}

unsigned long readpassphrase_console_mode(unsigned long original_mode, int flags)
{
    unsigned long mode = original_mode | ENABLE_LINE_INPUT | ENABLE_PROCESSED_INPUT;
    if (flags & RPP_ECHO_ON)
        mode |= ENABLE_ECHO_INPUT;
    else
        mode &= ~(unsigned long)ENABLE_ECHO_INPUT;
    return mode;
}

size_t readpassphrase_read_line(void * handle, char * buf, size_t bufsiz)
{
    size_t length = 0;
    char c;
    DWORD read = 0;

    /* One byte per `ReadFile`, never past the terminator: whatever follows the passphrase belongs to
     * the caller, which reads stdin through the raw handle as well. */
    while (ReadFile((HANDLE)handle, &c, 1, &read, NULL) && read == 1)
    {
        if (length + 1 < bufsiz)
            buf[length++] = c;
        if (c == '\n')
            break;
    }

    buf[length] = '\0';
    return length;
}

/* The original installs temporary signal handling so that an interrupt cannot leave the caller's
 * terminal with echo disabled. The console equivalent is a control handler that restores the mode
 * and then declines the event, so the application's own handler still runs. `SetConsoleCtrlHandler`
 * calls handlers in reverse registration order, so this one runs before the process-wide one.
 *
 * Windows runs a control handler on a thread of its own, concurrently with the prompt, so every
 * transition of the console mode happens under `restore_console_lock`, and so does every use of
 * `restore_console_handle`:
 * - `restore_console_armed` is set only while echo is disabled and the handle is open; whoever
 *   clears it - the handler or the normal cleanup - restores the original mode.
 * - `restore_console_interrupted` is set by the handler, so that a prompt which has registered the
 *   handler but not yet disabled echo does not disable it after the handler has run: the
 *   application's handler, which runs next, may be terminating the process.
 * Because the handler returns only after it has done its part under the lock, the console is left
 * in its original mode whichever order the two threads arrive in. */
static SRWLOCK restore_console_lock = SRWLOCK_INIT;
static HANDLE restore_console_handle = INVALID_HANDLE_VALUE;
static DWORD restore_console_mode = 0;
static int restore_console_armed = 0;
static int restore_console_interrupted = 0;

static BOOL WINAPI restoreConsoleModeHandler(DWORD type)
{
    (void)type;
    AcquireSRWLockExclusive(&restore_console_lock);
    if (restore_console_armed)
    {
        SetConsoleMode(restore_console_handle, restore_console_mode);
        restore_console_armed = 0;
    }
    restore_console_interrupted = 1;
    ReleaseSRWLockExclusive(&restore_console_lock);
    return FALSE;
}

/* The prompt must go to the terminal the passphrase is typed on, as the original writes it to the
 * tty it reads from. `stderr` is only the right destination when it has not been redirected away
 * from that console. */
static void writePrompt(HANDLE output, const char * text)
{
    WCHAR wide[1024];
    int converted;
    DWORD written = 0;

    if (output == INVALID_HANDLE_VALUE)
    {
        fputs(text, stderr);
        fflush(stderr);
        return;
    }

    converted = MultiByteToWideChar(CP_UTF8, 0, text, -1, wide, (int)(sizeof(wide) / sizeof(wide[0])));
    if (converted > 1)
        WriteConsoleW(output, wide, (DWORD)(converted - 1), &written, NULL);
}

char * readpassphrase(const char * prompt, char * buf, size_t bufsiz, int flags)
{
    HANDLE input;
    HANDLE own_input = INVALID_HANDLE_VALUE;
    HANDLE output = INVALID_HANDLE_VALUE;
    HANDLE own_output = INVALID_HANDLE_VALUE;
    DWORD original_mode = 0;
    DWORD unused_mode = 0;
    BOOL is_console;
    size_t length;
    char * p;

    if (bufsiz == 0)
    {
        errno = EINVAL;
        return NULL;
    }

    /* `CONIN$` is the console's input, which - unlike `STD_INPUT_HANDLE` - is still the keyboard
     * when stdin has been redirected. That is what makes a password prompt work in a pipeline. */
    if (!(flags & RPP_STDIN))
    {
        own_input = CreateFileA(
            "CONIN$", GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE, NULL, OPEN_EXISTING, 0, NULL);
    }

    if (own_input != INVALID_HANDLE_VALUE)
        input = own_input;
    else if (flags & RPP_REQUIRE_TTY)
    {
        errno = ENOTTY;
        return NULL;
    }
    else
        input = GetStdHandle(STD_INPUT_HANDLE);

    is_console = GetConsoleMode(input, &original_mode);
    if (!is_console && (flags & RPP_REQUIRE_TTY))
    {
        if (own_input != INVALID_HANDLE_VALUE)
            CloseHandle(own_input);
        errno = ENOTTY;
        return NULL;
    }

    /* When the passphrase is typed on the console, the prompt has to appear there too - otherwise
     * `clickhouse-client.exe < query.sql 2>prompt.log` waits for a keystroke with nothing on
     * screen. `stderr` is reused only when it is itself that console. */
    if (readpassphrase_prompt_needs_console_output(is_console, GetConsoleMode(GetStdHandle(STD_ERROR_HANDLE), &unused_mode)))
    {
        own_output = CreateFileA(
            "CONOUT$", GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE, NULL, OPEN_EXISTING, 0, NULL);
        output = own_output;
    }

    if (prompt && *prompt)
        writePrompt(output, prompt);

    if (is_console)
    {
        DWORD mode = (DWORD)readpassphrase_console_mode(original_mode, flags);

        AcquireSRWLockExclusive(&restore_console_lock);
        restore_console_handle = input;
        restore_console_mode = original_mode;
        restore_console_armed = 0;
        restore_console_interrupted = 0;
        ReleaseSRWLockExclusive(&restore_console_lock);

        /* Registered before echo is disabled, so that there is no moment at which echo is off and
         * an interrupt would not restore it. */
        SetConsoleCtrlHandler(restoreConsoleModeHandler, TRUE);

        AcquireSRWLockExclusive(&restore_console_lock);
        if (!restore_console_interrupted)
        {
            SetConsoleMode(input, mode);
            restore_console_armed = 1;
        }
        ReleaseSRWLockExclusive(&restore_console_lock);
    }

    {
        /* `ReadConsoleW` rather than a narrow read: the console hands over UTF-16, and going
         * through the active code page would mangle anything outside it. */
        WCHAR wide[1024];
        DWORD read = 0;
        int converted = 0;

        if (is_console)
        {
            if (!ReadConsoleW(input, wide, (DWORD)(sizeof(wide) / sizeof(wide[0])), &read, NULL))
                read = 0;

            /* The line terminator is not part of the passphrase. Drop it before converting: left
             * in, it takes room in `buf`, and a passphrase that fits only without it would make
             * the conversion fail as a whole. */
            while (read > 0 && (wide[read - 1] == L'\n' || wide[read - 1] == L'\r'))
                --read;

            converted = WideCharToMultiByte(CP_UTF8, 0, wide, (int)read, NULL, 0, NULL, NULL);
            if (converted > 0 && (size_t)converted <= bufsiz - 1)
            {
                WideCharToMultiByte(CP_UTF8, 0, wide, (int)read, buf, converted, NULL, NULL);
            }
            else if (converted > 0)
            {
                /* Longer than `buf`: keep what fits, as the POSIX `readpassphrase` does, but never
                 * split a UTF-8 sequence. Converting one character at a time keeps every prefix
                 * whole. */
                DWORD taken = 0;
                int used = 0;
                while (taken < read)
                {
                    const DWORD units = (IS_HIGH_SURROGATE(wide[taken]) && taken + 1 < read) ? 2 : 1;
                    const int size = WideCharToMultiByte(CP_UTF8, 0, wide + taken, (int)units, NULL, 0, NULL, NULL);
                    if (size <= 0 || (size_t)(used + size) > bufsiz - 1)
                        break;
                    WideCharToMultiByte(CP_UTF8, 0, wide + taken, (int)units, buf + used, size, NULL, NULL);
                    used += size;
                    taken += units;
                }
                converted = used;
            }
            buf[converted > 0 ? converted : 0] = '\0';
        }
        else
        {
            /* Not `fgets`: the C runtime's stream buffer would read ahead past the line, and the
             * query or the data that follow the passphrase on a redirected stdin would be lost to
             * the raw reads of the client. */
            readpassphrase_read_line(input, buf, bufsiz);
        }
    }

    if (is_console)
    {
        /* Disarmed under the lock before the handler is unregistered and before `own_input` is
         * closed below, so a handler still running on its own thread never touches a closed handle. */
        AcquireSRWLockExclusive(&restore_console_lock);
        if (restore_console_armed)
        {
            SetConsoleMode(input, original_mode);
            restore_console_armed = 0;
        }
        restore_console_handle = INVALID_HANDLE_VALUE;
        ReleaseSRWLockExclusive(&restore_console_lock);
        SetConsoleCtrlHandler(restoreConsoleModeHandler, FALSE);

        if (!(flags & RPP_ECHO_ON))
        {
            /* The user's Enter was not echoed, so the cursor is still on the prompt's line. */
            writePrompt(output, "\n");
        }
    }

    if (own_output != INVALID_HANDLE_VALUE)
        CloseHandle(own_output);

    if (own_input != INVALID_HANDLE_VALUE)
        CloseHandle(own_input);

    /* Strip the line terminator, which on Windows is two characters. */
    length = strlen(buf);
    while (length > 0 && (buf[length - 1] == '\n' || buf[length - 1] == '\r'))
        buf[--length] = '\0';

    for (p = buf; *p; ++p)
    {
        if (flags & RPP_SEVENBIT)
            *p &= 0x7f;
        if (flags & RPP_FORCELOWER)
            *p = (char)tolower((unsigned char)*p);
        if (flags & RPP_FORCEUPPER)
            *p = (char)toupper((unsigned char)*p);
    }

    return buf;
}

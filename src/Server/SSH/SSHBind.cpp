#include <Server/SSH/SSHBind.h>

#if USE_SSH && defined(OS_LINUX)

#include <base/errnoToString.h>
#include <base/types.h>
#include <stdexcept>
#include <fmt/format.h>
#include <unistd.h>
#include <Common/Exception.h>
#include <Common/clibssh.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int SSH_EXCEPTION;
}

}

namespace ssh
{

SSHBind::SSHBind() : bind(ssh_bind_new(), &deleter)
{
    if (!bind)
    {
        throw DB::Exception(DB::ErrorCodes::SSH_EXCEPTION, "Failed to create ssh_bind");
    }
}

SSHBind::~SSHBind() = default;

SSHBind::SSHBind(SSHBind && other) noexcept = default;

SSHBind & SSHBind::operator=(SSHBind && other) noexcept = default;

void SSHBind::setHostKey(const std::string & key_path)
{
    if (ssh_bind_options_set(bind.get(), SSH_BIND_OPTIONS_HOSTKEY, key_path.c_str()) == SSH_OK)
        return;

    String error = getError();
    if (!error.empty())
        throw DB::Exception(DB::ErrorCodes::SSH_EXCEPTION, "Failed setting host key {} in sshbind due to {}", key_path, error);

    /// libssh does not set an error message when it fails to import the key file, so find the reason here.
    if (access(key_path.c_str(), R_OK) != 0)
        throw DB::Exception(
            DB::ErrorCodes::SSH_EXCEPTION, "Failed setting host key {} in sshbind: cannot read the file: {}", key_path, errnoToString());

    /// libssh logs the exact reason only at the trace level.
    throw DB::Exception(
        DB::ErrorCodes::SSH_EXCEPTION,
        "Failed setting host key {} in sshbind: the file cannot be loaded as a private key (invalid, encrypted or unsupported format)",
        key_path);
}

void SSHBind::setBanner(const std::string & banner)
{
    if (ssh_bind_options_set(bind.get(), SSH_BIND_OPTIONS_BANNER, banner.c_str()) != SSH_OK)
        throw DB::Exception(DB::ErrorCodes::SSH_EXCEPTION, "Failed setting banner in sshbind due to {}", getError());
}

String SSHBind::getError()
{
    return String(ssh_get_error(bind.get()));
}

void SSHBind::disableDefaultConfig()
{
    bool enable = false;
    if (ssh_bind_options_set(bind.get(), SSH_BIND_OPTIONS_PROCESS_CONFIG, &enable) != SSH_OK)
        throw DB::Exception(DB::ErrorCodes::SSH_EXCEPTION, "Failed disabling default config in sshbind due to {}", getError());
}

void SSHBind::setFd(int fd)
{
    ssh_bind_set_fd(bind.get(), fd);
}

void SSHBind::listen()
{
    if (ssh_bind_listen(bind.get()) != SSH_OK)
        throw DB::Exception(DB::ErrorCodes::SSH_EXCEPTION, "Failed listening in sshbind due to {}", getError());
}

void SSHBind::acceptFd(SSHSession & session, int fd)
{
    if (ssh_bind_accept_fd(bind.get(), session.getInternalPtr(), fd) != SSH_OK)
        throw DB::Exception(DB::ErrorCodes::SSH_EXCEPTION, "Failed accepting fd in sshbind due to {}", getError());
}

void SSHBind::deleter(BindPtr bind)
{
    ssh_bind_free(bind);
}

}

#endif

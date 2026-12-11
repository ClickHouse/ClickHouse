## How To Generate Changelog

Generate github token:
* https://github.com/settings/tokens - enable the `read:org` scope and nothing else, see "Pull requests of AI agents" below.

Dependencies:
```
sudo apt-get update
sudo apt-get install git python3 python3-thefuzz python3-github
python3 changelog.py -h
```

Usage example:

Note: The working directory is ClickHouse/utils/changelog

```bash
GITHUB_TOKEN="<your token>"

python3 changelog.py --output=changelog-v22.4.1.2305-prestable.md --gh-user-or-token="$GITHUB_TOKEN" v21.6.2.7-prestable
python3 changelog.py --output=changelog-v22.4.1.2305-prestable.md --gh-user-or-token="$USER" --gh-password="$PASSWORD" v21.6.2.7-prestable
```

The script requests every pull request and the author of every entry from GitHub, and a token has a limit of 5000 requests per hour. With `--reuse-entries-from=../../CHANGELOG.md`, a pull request that already has an entry in that file is not requested: the entry is copied as it is.

### Pull requests of AI agents

The entry of a pull request written by an AI agent (`groeneai`, `clickgapai` and the other accounts of `AI_AGENT_AUTHORS`) also says who merged it:

```
* Fix something. [#123456](https://github.com/ClickHouse/ClickHouse/pull/123456) ([Groene AI](https://github.com/groeneai), merged by [Alexey Milovidov](https://github.com/alexey-milovidov)).
```

These are the members of the organization who approved the pull request. If nobody approved it, it is the person who merged it, that is, added it to the merge queue. Robots (`robot-clickhouse` and the like) and the agents themselves are never named.

Most members keep their membership private, and GitHub shows it only to a token that may see it, so for a changelog with such entries the token has to belong to a member of the organization and have the `read:org` scope. With another token the script stops with an error; with `--allow-missing-merged-by` it writes these entries without `merged by` instead.

To add `merged by` to the entries of a changelog that is already written:

```bash
python3 changelog.py -v --gh-user-or-token="$GITHUB_TOKEN" --add-merged-by ../../CHANGELOG.md
```

## How to use it on Mac

Python has notoriously poor developer experience - it is a pile of garbage.

Here is how to use it (variant 1 with `uv`):

```bash
uv run --no-project --with-requirements requirements.txt changelog.py --gh-user-or-token ghp_... --from a79faf5da8027c201a94cdc5c9a6a1d7852d69b5 95ccb0e1a86fd26a50b11a9479586e973dba66ce
```

Here is how to use it (variant 2 with `venv`):

```bash
brew install python
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
./changelog.py --gh-user-or-token ghp_... --from a79faf5da8027c201a94cdc5c9a6a1d7852d69b5 95ccb0e1a86fd26a50b11a9479586e973dba66ce
```

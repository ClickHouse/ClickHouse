from ci.infrastructure.clickhouse import CLICKHOUSE

# The list praktika loads (settings.CLOUD_INFRASTRUCTURE_CONFIG_PATH). Keep this
# file thin: each project's CloudInfrastructure.Config lives in its own module
# and is imported here. The private fork lists its own config instead.
PROJECTS = [CLICKHOUSE]

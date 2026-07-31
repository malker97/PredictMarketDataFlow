#!/bin/sh
set -eu

service=${1:-}
action=${2:-}

case "$service" in
    pm-marketdata@*|pm-validator@*|pm-soak-validator|pm-soak-validator.service|pm-dashboard|pm-dashboard.service|redis|redis.service|redis-server|redis-server.service)
        case "$action" in
            start|stop|force-stop|restart|try-restart|reload|force-reload)
                echo "policy-rc.d denied package-driven $action for protected service $service" >&2
                exit 101
                ;;
        esac
        ;;
esac

exit 0

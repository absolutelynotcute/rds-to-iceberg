#!/bin/sh
set -eu
umask 077
cd "$(mktemp -d)"
mkdir config
: "${ICE1_CAPTURE_PROPERTIES:?expected private connector configuration}"
printf '%s\n' "$ICE1_CAPTURE_PROPERTIES" > config/application.properties
unset ICE1_CAPTURE_PROPERTIES
for key in 'debezium.source.offset.storage=io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore' 'debezium.source.provide.transaction.metadata=true'; do
    grep -Fqx "$key" config/application.properties || exit 64
done
if grep -q 'MySqlConnector' config/application.properties; then
    grep -Fqx 'debezium.source.schema.history.internal=io.debezium.storage.jdbc.history.JdbcSchemaHistory' config/application.properties || exit 64
fi
exec java -Xmx1g -cp "/opt/debezium-server:/opt/debezium-server/lib/*" IceCapture

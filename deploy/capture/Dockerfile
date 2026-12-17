FROM eclipse-temurin:25-jre@sha256:daac5882d913911e9e6a8636545b89fa774963a97a2f18f57825d288246ff15a AS runtime
WORKDIR /opt
ADD --checksum=sha256:259c7e574ababfa2a868072c2e5647b8dec09fd7531f9902a60bb9bb1dfde370 https://repo.maven.apache.org/maven2/io/debezium/debezium-server-dist/3.2.4.Final/debezium-server-dist-3.2.4.Final.tar.gz /tmp/server.tar.gz
RUN tar xzf /tmp/server.tar.gz && rm /tmp/server.tar.gz && chmod -R a+rX /opt/debezium-server
COPY --chmod=555 start.sh /opt/start.sh
ADD --chmod=444 --checksum=sha256:90a6f1a7978a1b1b096dca6c57511ca48d3b8cf052f8e704baf358f34ea2f21b https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem /opt/rds.pem
RUN set -eu; awk '/BEGIN CERTIFICATE/{n++} n>0 {print > ("/tmp/ca-" n ".pem")}' /opt/rds.pem; for cert in /tmp/ca-*.pem; do keytool -importcert -noprompt -cacerts -storepass changeit -alias "$(basename "$cert")" -file "$cert"; done; rm -f /tmp/ca-*.pem
USER 65532:65532
ENTRYPOINT ["/opt/start.sh"]
FROM eclipse-temurin:25-jdk@sha256:a3004be8af9de358fb952d3535a3c3475d16d32430b9dff29f91a6fb8f9c8677 AS builder
COPY --from=runtime /opt/debezium-server/lib/ /lib-ice1/
COPY IceCapture.java /src/
RUN javac -proc:none -cp '/lib-ice1/*' -d /out /src/IceCapture.java
FROM runtime
COPY --chmod=644 --from=builder /out/IceCapture.class /opt/debezium-server/

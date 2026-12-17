# kafka-topic-monitor
A stand alone service that reads kafka topic offsets and reports metrics using 
metrics4j to your favorite time-series database (see https://github.com/kairosdb/metrics4j for details)

You can run multiple monitors against a single Kafka cluster for redundancy and fail over.  The Kafka Topic Montior
will divide the work between each instance by using internal kafka topics.  This provides a reliable platform
for alerts to detect when consumers are having problems.

### Metrics that this service will report
For metric names and configuring the destination please see the metrics4j.conf file
  * Topic producer count - count of events for each topic being produced.
  * Topic/group consumer count - count of events consumed for each group/topic tuple.
  * Group/topic/partition lag - difference between the offset and the head of the topic for each group/topic/patition tuple.
  * Group/topic lag summary - same as above but a summary across all partitions (faster dashboard loading when you have a lot of partitions).
  * Group time to process - A rough calculation based on the consumer rate for the group and the amount of lag.
  * Offset age - time in milliseconds since the offset has been updated (data used to alert when a consumer has stopped functioning)
  * Stale offset age - Similar to offset age but is only reported when the partition also has a lag.
  
## Testing
This service uses Jooby as the service framework so the easiest way to run it is 
the following command line
>mvn jooby:run

## Deployment
The project is packaged with stork.  Calling `mvn package` will create a complete
install directory under target/stork

A container image can be built using the Containerfile in this directory, for
example:

```sh
# podman
podman image build -t kafka-topic-monitor:latest .

# docker
docker build -t kafka-topic-monitor:latest -f Containerfile .
```

Pre-built images are available at https://hub.docker.com/r/kairosdb/kafka-monitor

## Metrics plugins
The container image bundles the metrics4j plugins (kairosdb, prometheus, logback, otel and influxdb), each with its
dependency jars, under `/app/plugins/metrics4j/{NAME}/`.  The files are root-owned and read-only to the app user.
None of them are enabled by default; to use one, point `_folder` at its directory in your own metrics4j config,
for example:

```
sinks {
  pulse: {
    _class: "org.kairosdb.metrics4jplugin.kairosdb.KairosSink"
    _folder: "/app/plugins/metrics4j/kairosdb"
    host-url: "https://kairos.example.com:443"
  }
}
```

To supply your config, mount it over `/app/conf/metrics4j.conf`, or override `JAVA_APP_OPTS` to point at another path
(setting `METRICS4J_CONFIG` at run time has no effect, the image bakes it into `JAVA_APP_OPTS` when it is built):

```sh
docker run -e JAVA_APP_OPTS="-DMETRICS4J_CONFIG=/mnt/cfg/metrics4j.conf -Dlogback.configurationFile=/app/conf/logback-container.xml" ...
```

The plugin version follows `metrics4j.version` in `pom.xml`.  To bump it, run
`tools/metrics4j-plugins/bump.sh <version>` (needs `mvn` and `gh`), review the diff, run `mvn test` and commit.
The script also adds a module for any plugin that is new in that release.

## Configuration
All configuration is done in application.conf see the comments in the file for details

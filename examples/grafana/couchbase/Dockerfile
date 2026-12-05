FROM couchbase:8.0.3@sha256:9b29f2302ec88ddf46b3004f55b3ab7dd48d8db3d18a00f0ae2c8c53283f755e

COPY configure.sh /opt/couchbase
RUN chmod +x /opt/couchbase/configure.sh

CMD ["/opt/couchbase/configure.sh"]

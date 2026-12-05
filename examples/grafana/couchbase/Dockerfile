FROM couchbase:7.6.5@sha256:9a967e108d415da65f650083acfbd9ea357250e1abafcfb4aa8114e22ed7d69e

COPY configure.sh /opt/couchbase
RUN chmod +x /opt/couchbase/configure.sh

CMD ["/opt/couchbase/configure.sh"]

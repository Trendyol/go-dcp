FROM couchbase:8.0.4@sha256:41fa862e1cf0fd6614a72bdffdc5b3afeab2d56378edadc3d4bfccc2287a8bb1

COPY configure.sh /opt/couchbase
RUN chmod +x /opt/couchbase/configure.sh

CMD ["/opt/couchbase/configure.sh"]

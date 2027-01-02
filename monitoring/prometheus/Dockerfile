FROM prom/prometheus:v3.9.1
COPY prometheus.yml reconciliation.yml reconciliation.test.yml /etc/prometheus/
RUN /bin/promtool check config /etc/prometheus/prometheus.yml
RUN cd /etc/prometheus && /bin/promtool test rules reconciliation.test.yml

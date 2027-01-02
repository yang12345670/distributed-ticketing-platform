keepalive_requests 50000;

# Backend metrics are for private, per-replica scraping only.
location ^~ /metrics {
    return 404;
}

location / {
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_connect_timeout 1s;
    proxy_send_timeout 10s;
    proxy_read_timeout 15s;
    # Omit non_idempotent. Nginx may retry a failed connection, but it
    # must never resend a POST that it already sent to another server.
    proxy_next_upstream error timeout;
    proxy_next_upstream_tries 3;
    proxy_next_upstream_timeout 3s;
    proxy_pass http://ticket_api/;
}

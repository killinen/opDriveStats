#!/bin/sh
# Certbot deploy hook: load renewed certificates after validating Nginx.
set -eu

/usr/sbin/nginx -t
/usr/sbin/nginx -s reload

FROM memcached:1.6.45@sha256:6b0fd5e4e0d5cce66bb9262363324e35fa3873866aa6f6f8f31acb4a10934923

USER root

# Install SASL utilities and mechanism plugins
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        sasl2-bin \
        libsasl2-modules \
        libsasl2-modules-db && \
    rm -rf /var/lib/apt/lists/*

# Create SASL configuration
RUN mkdir -p /etc/sasl2
RUN echo "mech_list: plain" > /etc/sasl2/memcached.conf

# Create SASL user (testuser/testpass) with explicit realm
RUN echo "testpass" | saslpasswd2 -a memcached -c -u localhost testuser -p

# Set environment for SASL password database
ENV MEMCACHED_SASL_PWDB=/etc/sasldb2

# Run memcached with SASL enabled
CMD ["memcached", "-m", "64", "-vv", "-S", "-u", "root"]

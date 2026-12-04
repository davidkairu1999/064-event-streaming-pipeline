FROM docker.io/redpandadata/redpanda:v26.3.1@sha256:260532f70fd840bf2159106bd4ef900f199c1f5ca2a23cb362642320513b90f5

ARG P100_PROJECT
USER 0:0

# Upgrade only the eleven packages with fixes identified by the retained scans.
# APT authenticates Debian's public repositories with the bundled keyring.
# trixie-security supplies krb5, libzstd, and shadow; trixie main supplies glibc/nghttp2.
RUN set -eu; \
    export LC_ALL=C DEBIAN_FRONTEND=noninteractive; \
    test -r /usr/share/keyrings/debian-archive-keyring.gpg; \
    mkdir -p /tmp/p100-apt-lists/partial; \
    printf '%s\n' 'deb [signed-by=/usr/share/keyrings/debian-archive-keyring.gpg] https://deb.debian.org/debian-security trixie-security main' 'deb [signed-by=/usr/share/keyrings/debian-archive-keyring.gpg] https://deb.debian.org/debian trixie main' > /tmp/p100-apt.list; \
    apt_security() { apt-get -o Dir::Etc::sourcelist=/tmp/p100-apt.list -o Dir::Etc::sourceparts=- -o Dir::State::lists=/tmp/p100-apt-lists -o Acquire::Retries=1 -o Acquire::https::Timeout=30 "$@"; }; \
    set -- krb5-locales=1.21.3-5+deb13u2 libgssapi-krb5-2=1.21.3-5+deb13u2 libk5crypto3=1.21.3-5+deb13u2 libkrb5-3=1.21.3-5+deb13u2 libkrb5support0=1.21.3-5+deb13u2 libzstd1=1.5.7+dfsg-1+deb13u1 libc-bin=2.41-12+deb13u5 libc6=2.41-12+deb13u5 libnghttp2-14=1.64.0-1.1+deb13u2 login.defs=1:4.17.4-2+deb13u1 passwd=1:4.17.4-2+deb13u1; \
    for specification in "$@"; do dpkg-query -W "${specification%%=*}" >/dev/null; done; \
    apt_security update; \
    apt_security --simulate --only-upgrade --no-remove --no-install-recommends install "$@" > /tmp/p100-apt-plan; \
    awk '/^Remv / { bad=1 } /^Inst / { if ($2 !~ /^(krb5-locales|libgssapi-krb5-2|libk5crypto3|libkrb5-3|libkrb5support0|libzstd1|libc-bin|libc6|libnghttp2-14|login[.]defs|passwd)$/) bad=1; count++ } END { exit (bad || count != 11) }' /tmp/p100-apt-plan; \
    apt_security --yes --only-upgrade --no-remove --no-install-recommends install "$@"; \
    for specification in "$@"; do test "$(dpkg-query -W -f='${Version}' "${specification%%=*}")" = "${specification#*=}"; done; \
    rm -rf /tmp/p100-apt-lists /tmp/p100-apt.list /tmp/p100-apt-plan /var/cache/apt/archives/*.deb

LABEL org.project100.mission="064" \
      org.project100.instance="${P100_PROJECT}" \
      org.project100.base-image="docker.io/redpandadata/redpanda:v26.3.1@sha256:260532f70fd840bf2159106bd4ef900f199c1f5ca2a23cb362642320513b90f5"

USER 101:101

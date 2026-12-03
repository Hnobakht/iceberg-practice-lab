FROM apache/hadoop:3.4.3
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openssh-server coreutils \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -s /bin/bash lab \
    && echo 'lab:lab' | chpasswd \
    && mkdir -p /run/sshd /mnt/sftp/DEBUG_CSV \
    && chown -R lab:lab /mnt/sftp \
    && printf 'PasswordAuthentication yes\nPermitRootLogin no\nAllowUsers lab\n' > /etc/ssh/sshd_config.d/90-lab.conf
COPY --chmod=0755 hdfs /usr/local/bin/hdfs
ENTRYPOINT ["/bin/bash", "-c", "ssh-keygen -A && exec /usr/sbin/sshd -D -e"]

# The container mechanism's runner image (`machine_host::container`, machine
# §3.2): scaffolding only. The user's rootfs is the disk image `init.sh`
# loop-mounts and chroots into, so this image must match its architecture.
#
# util-linux for losetup and mount; socat because the host reaches the guest
# agent's unix socket through `docker exec`.
FROM alpine:3.20
RUN apk add --no-cache util-linux socat
COPY init.sh /init.sh
# So a copy of this directory that lost the mode bit fails at build, not start.
RUN chmod 0755 /init.sh
ENTRYPOINT ["/init.sh"]

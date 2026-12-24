# AWS Emulator (https://github.com/aws/aws-emulator), installed from AWS's own package.
# AWS publishes packages, not a container image, so this builds one.
#
# AWS publishes only the latest build at this address, so the version cannot be pinned
# here: each build of this image installs whatever is current. pipeyard was last tested
# with the version below, and the build says so if it installs a different one. To hold a
# version still, keep the built image (CI caches it, keyed on this file).
FROM amazonlinux:2023
ARG TARGETARCH
ARG TESTED_WITH=1.0.1380
RUN arch=$([ "$TARGETARCH" = "arm64" ] && echo aarch64 || echo x86_64) \
 && dnf install -y \
      "https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/latest/aws-emulator-${arch}.rpm" \
 && dnf clean all \
 && installed=$(rpm -q --queryformat '%{VERSION}' aws-emulator) \
 && echo "AWS Emulator ${installed} installed" \
 && if [ "$installed" != "$TESTED_WITH" ]; then \
      echo "NOTE: pipeyard was last tested with AWS Emulator ${TESTED_WITH}, not ${installed}."; fi \
 && mkdir -p /home/emulator && chown 1000:1000 /home/emulator
ENV HOME=/home/emulator
USER 1000:1000
EXPOSE 9297
ENTRYPOINT ["aws-emulator", "--bind", "0.0.0.0"]

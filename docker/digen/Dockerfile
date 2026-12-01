# DIGen (TPC-DI data generator) v1.1.0 + bundled PDGF were built for Java 7/8.
# PDGF breaks on Java 9+ (it assumes the system classloader is a URLClassLoader),
# so we pin Java 8.
#
# Tools/ is mounted at /digen at runtime (gitignored, large); output goes to /data.
# See generate.sh for the required mounts and the -t flag.
FROM eclipse-temurin:8-jre

WORKDIR /digen

ENTRYPOINT ["java", "-jar", "DIGen.jar", "-o", "/data"]
CMD ["-sf", "3"]

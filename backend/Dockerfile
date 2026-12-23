# syntax=docker/dockerfile:1
FROM maven:3.9.9-eclipse-temurin-21-alpine AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -B dependency:go-offline
COPY src ./src
RUN mvn -B clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
RUN addgroup -S runweave && adduser -S runweave -G runweave \
    && mkdir -p /var/lib/runweave/artifacts \
    && chown -R runweave:runweave /var/lib/runweave
USER runweave
COPY --from=build /app/target/runweave-backend-*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "exec java ${JAVA_OPTS:--XX:+UseG1GC -XX:MaxRAMPercentage=70.0} -jar /app/app.jar"]

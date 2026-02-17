FROM sbtscala/scala-sbt:eclipse-temurin-17.0.15_6_1.10.11_2.13.16 AS build
WORKDIR /app
COPY project/build.properties project/build.properties
COPY project/plugins.sbt project/plugins.sbt
COPY build.sbt build.sbt
RUN sbt update
COPY src src
RUN sbt assembly

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/scala-2.13/pekko-patterns.jar app.jar
CMD ["java", "-jar", "app.jar"]

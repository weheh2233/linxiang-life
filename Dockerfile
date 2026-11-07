# ---------- 构建阶段 ----------
FROM maven:3.8-eclipse-temurin-11 AS build
WORKDIR /build

# 先只拷贝 pom，利用镜像层缓存跳过重复下载依赖
COPY settings-docker.xml /root/.m2/settings.xml
COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B -q clean package -DskipTests

# ---------- 运行阶段 ----------
FROM eclipse-temurin:11-jre-alpine
WORKDIR /app

# 时区对齐，避免日志和业务时间差 8 小时
RUN apk add --no-cache tzdata && \
    cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && \
    echo "Asia/Shanghai" > /etc/timezone

COPY --from=build /build/target/*.jar app.jar

EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/app.jar"]

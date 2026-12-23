# OPS-809 최소 조회 화면 이미지. build context = frontend/
# 정적 파일을 nginx가 내보내고 /api 는 같은 compose의 backend로 넘긴다(같은 출처라 CORS 불필요).
# OPS-804: 단일 LB(infra/compose.lb.yml)도 이 빌드를 재사용한다. NGINX_IMAGE 로 실행 단계 이미지만 바꾼다.
#   기본값은 기존 prototype 그대로다. LB 는 upstream resolve 가 되는 1.27.3 이상 정확한 버전을 넘긴다.

ARG NGINX_IMAGE=nginx:1.27-alpine

# 실제 로그 스키마(저장소 밖). 넘기지 않으면 빈 단계라 샘플 스키마로 빌드한다.
#   docker build --build-context schema=data/schema --build-arg OHT_SCHEMA=real … 또는 infra/compose.schema.yml
FROM scratch AS schema

FROM node:24-alpine AS build
# 샘플(기본) · 실제 빌드의 캐시를 첫 단계부터 가른다. BuildKit 은 schema 빌드 컨텍스트의 내용을 캐시 판정에 쓰지 않아서,
# 이 값 없이 두면 실제 스키마로 빌드한 결과를 샘플 빌드가 그대로 재사용한다(--build 를 붙여도). 반대 방향도 같다.
# 실제 스키마로 빌드할 때는 real 을 넘긴다(compose.schema*.yml 이 넘긴다).
ARG OHT_SCHEMA=sample
RUN echo "$OHT_SCHEMA" > /schema-kind
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
COPY --from=schema / /schema/
# 샘플 빌드는 스키마 폴더를 비우고 빌드한다(실제 파일이 섞여 들어와도 화면에 담기지 않게).
RUN if [ "$OHT_SCHEMA" != real ]; then rm -rf /schema && mkdir /schema; fi
ENV OHT_SCHEMA_DIR=/schema
RUN npm run build

FROM ${NGINX_IMAGE}
# 이 단계도 샘플 · 실제 캐시를 가른다. 앞 단계 결과가 달라도 COPY --from 이 다른 쪽 캐시를 가져온 적이 있다.
ARG OHT_SCHEMA=sample
RUN echo "$OHT_SCHEMA" > /schema-kind
COPY --from=build /src/dist /usr/share/nginx/html
# 프록시 설정(infra/frontend/nginx.conf)은 compose가 read-only로 mount한다.
# LB 는 infra/lb/nginx.conf 와 templates/ 를 mount 한다.

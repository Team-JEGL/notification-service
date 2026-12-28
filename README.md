# notification-service

Phase 04에 앞서 인증·비밀번호 재설정 이메일을 비동기로 발송합니다. Kotlin, Java 25, Spring Boot 4, PostgreSQL, Kafka를 사용합니다.

## 릴리스

- main에 있는 커밋에 `vX.Y.Z` 태그를 push하면 `release.yml`이 기존 CI를 다시 실행하고, 통과한 실행 JAR을 GitHub Release에 올립니다. 형식이 다르거나 main에 없는 커밋의 태그, 이미 릴리스(초안 포함)가 있는 태그는 실패하며 덮어쓰지 않습니다.
- 게시 job은 초안을 만들기 직전, 공개 직전, 공개 직후에 원격 태그가 빌드한 커밋을 가리키는지 확인하고 다르면 실패합니다. 공개 전에 실패하면 초안이 남으므로 사람이 확인해 지웁니다. 공개 후 확인이 실패하면 먼저 실제 릴리스 상태(공개 여부, 태그가 가리키는 커밋, 파일)를 확인합니다. 파일 잠금(Immutable Releases)을 켠 뒤에는 릴리스를 지워도 같은 태그 이름을 다시 쓸 수 없으므로 새 버전으로 복구합니다. 확인과 게시 사이의 짧은 틈은 코드로 막을 수 없으며, 저장소의 태그 보호 규칙(태그 수정·삭제 금지)으로 막습니다. 이 규칙은 별도로 설정해야 합니다.
- 올리는 파일은 `notification-service.jar`, `notification-service.jar.sha256`, 버전·커밋 SHA·SHA-256을 기록한 `notification-service.release.json`입니다. 받은 디렉터리에서 `sha256sum --check --strict notification-service.jar.sha256`으로 확인합니다.
- PR의 CI는 같은 파일을 만들어 검사하고 workflow artifact `release-notification-service`로 3일간 보관합니다. 릴리스는 만들지 않습니다.
- 저장소와 릴리스는 공개입니다. `scripts/release-package.sh`는 JAR의 리소스가 커밋된 `src/main/resources`와 다르거나 예상하지 않은 파일이 있으면 실패합니다.

## 발송 요청

`POST /api/v1/emails`는 `notification-service` audience 및 `notification.email:send` scope가 있는 RS256 서비스 토큰을 요구합니다. 기본 허용 클라이언트는 `svc-auth-service`입니다. `Idempotency-Key`는 소문자 UUIDv7입니다.

요청에는 UUIDv7 `userId`, `recipient`, `template` (`EMAIL_VERIFICATION` 또는 `PASSWORD_RESET`), `locale`, `params.actionUrl`, UTC `params.expiresAt`가 필요합니다. 링크에는 HTTPS를 사용합니다. 템플릿은 한국어를 지원하며 다른 언어는 영어로 표시합니다. 접수 응답은 `202 {"deliveryId":"<UUIDv7>"}`입니다. 동일 클라이언트의 동일 키와 요청에는 기존 응답을 재현합니다. 처리 중 충돌은 409, 본문 불일치는 422이며 오류는 RFC 9457 형식입니다.

PostgreSQL에 접수 행과 발행 상태를 같은 트랜잭션으로 저장합니다. Outbox가 Kafka 브로커 수락을 확인한 뒤 발행 시각을 기록합니다. 브로커 수락 후 기록 실패 시 이벤트를 재발행할 수 있으며 Inbox가 같은 ID의 중복 발송을 막습니다. 내부 토픽의 Kafka 키는 `deliveryId`이며 값은 `{"deliveryId":"<UUIDv7>"}`입니다. 수신자 주소, 본문, 인증 링크는 PostgreSQL에 AES-256-GCM으로 암호화해 저장하고 발송 성공 또는 최종 실패 시 삭제합니다. 멱등 재응답에는 키 기반 요청 지문과 배달 ID를 사용합니다.

## 실행 및 운영 설정

Java 25에서 `./gradlew build`를 실행합니다. 테스트에는 Docker가 필요합니다. Kafka·PostgreSQL·Mailpit는 Testcontainers로 구동하고 JWT 발급자와 Resend는 로컬 모의 서버를 사용합니다. Windows에서는 `gradlew.bat build`를 사용합니다.

| 환경 변수 | 값 |
|---|---|
| `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` | 서비스 전용 PostgreSQL 연결 |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS`, `NOTIFICATION_CONSUMER_GROUP` | Kafka 연결과 발송 소비자 그룹 |
| `NOTIFICATION_DELIVERY_TOPIC`, `NOTIFICATION_DLT_TOPIC` | 인프라에서 미리 생성할 내부 발송 토픽과 DLT |
| `NOTIFICATION_JWT_ISSUER`, `NOTIFICATION_JWT_JWKS` | 토큰 issuer와 HTTPS JWKS URL |
| `NOTIFICATION_JWT_CLIENT_ID` | 서비스 토큰의 허용 클라이언트 ID. 기본 `svc-auth-service` |
| `NOTIFICATION_PAYLOAD_KEY` | 32바이트 AES 키의 표준 Base64. 애플리케이션 인스턴스 전체에 같은 Secret을 주입 |
| `NOTIFICATION_MAX_ATTEMPTS`, `NOTIFICATION_RETRY_DELAY_MS` | 총 제공자 호출 상한 1–10회와 초기 지연 1–900,000ms. 기본 8회와 30초 |
| `NOTIFICATION_OUTBOX_POLL_MS` | Outbox 조회 간격. 기본 500ms |
| `NOTIFICATION_SSE_MAXPERUSER` | 인스턴스 내 사용자별 동시 SSE 연결 한도 (`notification.sse.max-per-user`). 양의 정수, 기본 2 |
| `NOTIFICATION_SSE_MAXPERINSTANCE` | 인스턴스 전체 동시 SSE 연결 한도 (`notification.sse.max-per-instance`). 양의 정수, 기본 32 |
| `NOTIFICATION_PROVIDER`, `NOTIFICATION_FROM` | 로컬·CI는 `smtp`, 운영은 `resend`. 발신 주소를 지정 |
| `SPRING_MAIL_HOST`, `SPRING_MAIL_PORT` | Mailpit SMTP 연결 |
| `NOTIFICATION_RESEND_ENDPOINT`, `NOTIFICATION_RESEND_API_KEY` | Resend HTTPS URL `https://api.resend.com/emails` 및 발송 권한을 제한한 API 키 |

운영 발신 도메인은 Resend에서 검증해야 합니다. Kafka는 SASL_SSL과 내부 토픽 쓰기·읽기, 소비자 그룹 사용 및 DLT 쓰기에 필요한 ACL을 적용합니다. HTTP 헤더·본문 및 SMTP 프로토콜 덤프를 비활성화합니다. 암호화 키 교체 절차에서는 미처리 암호문과 기존 멱등 요청 지문의 호환성을 유지해야 합니다. 접수·Inbox·DLT의 메타데이터 보존 기간, WAL·백업 보존 정책과 키 교체는 운영에서 합의해야 합니다.

## 재시도와 복구

- DB 등 인프라 장애가 지속되면 실패한 Kafka 파티션을 지수 백오프로 일시정지합니다. 다른 파티션은 계속 처리합니다. 초기 30초부터 15분 상한까지 늘리며 레코드를 DLT로 넘기지 않습니다. 브로커 보존 기간 내에 복구해야 합니다. Outbox는 브로커 수락을 받지 못한 행을 다음 조회에서 다시 시도합니다.
- SMTP 연결 거절과 Resend 일시 실패는 Inbox에 다음 시각을 남깁니다. Resend 429에 `Retry-After`가 있으면 초 또는 HTTP 날짜 값을 읽어 지수 백오프와 비교해 더 오래 기다립니다. 최대 시도 횟수와 첫 시도 후 23시간의 상한을 적용합니다. Resend에는 동일 배달 ID를 멱등 키로 보냅니다. 동일한 발신 주소와 템플릿을 유지해야 합니다. [Resend 요청 멱등성](https://resend.com/changelog/idempotency-keys)
- `SENT`는 공급자 수락을 의미하며 Resend 응답 ID를 저장합니다. 확실한 최종 거절은 `FAILED`와 사유 코드를 남깁니다. 길이가 부족하거나 복호화한 데이터의 형식이 잘못된 경우 `PAYLOAD_UNAVAILABLE`로 종료합니다.
- Resend 401·403과 SMTP 인증 거절은 `PROVIDER_CONFIGURATION`, 키 오류 가능성이 있는 복호화 실패는 `PAYLOAD_DECRYPTION`으로 분류합니다. 암호문을 보존하고 Outbox가 `next_attempt_at` 이후에 같은 배달 ID를 다시 발행합니다. 다른 배달은 같은 파티션에서도 계속 처리됩니다. 복구 시도는 별도로 세며 초기 지연부터 두 배씩 늘어 최대 15분을 기다립니다. 이전 공급자 수락이 불확실한 인증 오류에는 기존 발송 시도 한도도 적용합니다.
- 복구 기한은 요청 생성 후 23시간과 링크 만료 시각 중 먼저 오는 시점입니다. 키 오류 경보가 나면 23시간 안에 복구해야 합니다. 이미 대기한 시간과 링크의 남은 유효 시간만큼 실제 복구 시간은 더 짧을 수 있습니다. 복호화 복구 기한을 넘긴 요청은 기존 만료 처리에 따라 암호문을 삭제합니다. 기존 요청에 만료 메타데이터가 없으면 23시간 상한을 적용하고 복호화가 가능할 때 링크 만료를 확인합니다. 경보 로그에는 배달 ID만 추가하며 DLT에는 포인터와 사유만 기록합니다.
- SMTP 타임아웃, 전송 중 프로세스 종료 또는 외부 수락 후 DB 기록 실패는 `SENDING`으로 남을 수 있습니다. 서비스는 자동으로 다시 발송하지 않습니다. 외부 수락 직전의 프로세스 종료 역시 이 상태로 남아 미발송이 될 수 있습니다.

1. DLT의 `topic`, `partition`, `offset`, `eventId`, `reason`으로 원본을 찾습니다. 파싱할 수 없는 ID는 `null`입니다. DLT 발행이 확인되어야 원본 오프셋을 커밋하며, 장애 경계에서 DLT 포인터는 중복될 수 있습니다.
2. `delivery_inbox.event_id`로 상태, `failure_reason`, `provider_id`, `updated_at`을 조회합니다. `SENT`이면 기록된 Resend ID로 공급자에서 상태를 확인합니다. `PROVIDER_CONFIGURATION`이면 발신 도메인·권한·자격 증명 주입을 확인하고 원인을 교정합니다.
3. `SENDING`이면 제공자 운영 로그에서 전송 시각과 멱등 키를 근거로 수락 여부를 확인합니다. 결과를 확정할 수 없으면 재접수를 보류합니다. 미수락이 확인되었거나 `FAILED`의 원인이 해소되면, 호출 서비스에서 새 유효 링크와 새 `Idempotency-Key`로 REST 요청을 제출합니다. 기존 Inbox 상태와 DLT 포인터는 감사에 남깁니다.

롤백 전에 V3 복구 대기 행(`recovery_reason`이 있는 `READY` 상태)과 저장된 사유 코드를 확인합니다. 이전 버전은 복구 기한과 시도 횟수를 같은 방식으로 처리하지 않으며, 그 버전에 없는 값이 `failure_reason`에 있으면 상태 조회에 실패할 수 있습니다. 이전 버전으로 소비자를 재개하기 전에 대기 건을 처리하거나 호환되는 상태 전환 절차를 검증합니다.

## 웹 알림

- 챌린지 완료, 배지 지급, 레벨 상승 CloudEvent를 소비합니다. 이벤트 ID에 고유 제약을 적용해 재수신을 처리하고, 표시용 식별자 또는 레벨 값만 저장합니다.
- 사용자 JWT의 UUID v7 `sub`로 알림을 분리합니다. 목록·미읽음 수·SSE에 `notification:read`, 읽음 처리에 `notification:write`가 필요합니다. PATCH 요청은 `application/merge-patch+json`의 `{"read":true}`를 사용합니다.
- 목록은 최신순이며 이전 응답의 `nextCursor`를 다음 요청에 전달합니다. SSE는 `Last-Event-ID`에 대응하는 본인 알림 이후의 저장된 알림을 순서대로 전송합니다. 헤더 없이 연결하면 연결 시점 이후에 생성된 알림을 전송합니다.
- SSE에 재연결할 때마다 클라이언트는 `GET /api/v1/notifications`와 `GET /api/v1/notifications/unread-count`를 다시 조회합니다. `Last-Event-ID` 재전송에는 다른 탭에서 처리한 읽음 상태 변경이 포함되지 않습니다. 목록을 갱신하면서 수신한 `notification.created`는 `notificationId`를 기준으로 중복을 제거합니다.
- 스트림은 접속에 사용한 JWT의 `exp` 시각에 종료됩니다. 새 JWT로 연결할 때 마지막으로 처리한 이벤트 ID를 `Last-Event-ID`로 다시 보냅니다. auth-service에서 세션을 폐기해도 이미 열린 스트림은 토큰 만료까지 유지될 수 있습니다.
- 사용자별 또는 인스턴스 전체의 연결 한도를 초과하면 `429 application/problem+json`과 `NOTIFICATION_STREAM_LIMIT_EXCEEDED` 코드가 반환됩니다. SSE는 한 번에 JDBC 연결 하나만 사용하며 공유 Hikari 풀은 최소 두 연결이 필요합니다.
- SSE 쿼리의 JDBC 실행 제한 시간은 2초입니다. 신규 연결이 1초 안에 SSE 쿼리 슬롯을 얻지 못하면 `503 application/problem+json`과 `DEPENDENCY_UNAVAILABLE` 코드가 반환됩니다.
- 웹 소비자 그룹은 기존 그룹 이름에 `.web`을 붙입니다. 제작 서비스의 계약 토픽 세 곳에 대한 읽기 권한이 필요합니다. 소비 실패 처리에는 기존 포인터 기반 DLT를 사용합니다. 신규 그룹에 커밋된 오프셋이 없으면 기존 earliest 정책에 따라 브로커에 남아 있는 이벤트부터 처리합니다.
- 형식이 잘못되었거나 본인 알림에서 찾을 수 없는 `Last-Event-ID`에는 `400 application/problem+json`과 `VALIDATION_FAILED` 코드가 반환됩니다. 기존 ID를 버리고 `GET /api/v1/notifications`를 페이지 순회해 누락된 알림을 복구합니다. 목록에서 복구한 최신 알림의 `notificationId`를 새 `Last-Event-ID`로 보내 다시 연결합니다. 목록이 비어 있으면 헤더 없이 연결한 뒤 목록을 다시 조회합니다.
- 운영 후속 결정은 SSE 재전송 보관 범위와 만료된 커서의 응답(D-C18), 알림 보존 및 탈퇴 후 처리(D-B13), WEB 전달 성공 이벤트의 발행 시점과 중복 규칙입니다. SSE 커서 오류 응답을 OpenAPI에 반영할지는 D-C18과 함께 확정합니다.

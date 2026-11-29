# notification-service

Phase 04에 앞서 인증·비밀번호 재설정 이메일을 비동기로 발송합니다. Kotlin, Java 25, Spring Boot 4, PostgreSQL, Kafka를 사용합니다.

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
| `NOTIFICATION_PROVIDER`, `NOTIFICATION_FROM` | 로컬·CI는 `smtp`, 운영은 `resend`. 발신 주소를 지정 |
| `SPRING_MAIL_HOST`, `SPRING_MAIL_PORT` | Mailpit SMTP 연결 |
| `NOTIFICATION_RESEND_ENDPOINT`, `NOTIFICATION_RESEND_API_KEY` | Resend HTTPS URL `https://api.resend.com/emails` 및 발송 권한을 제한한 API 키 |

운영 발신 도메인은 Resend에서 검증해야 합니다. Kafka는 SASL_SSL과 내부 토픽 쓰기·읽기, 소비자 그룹 사용 및 DLT 쓰기에 필요한 ACL을 적용합니다. HTTP 헤더·본문 및 SMTP 프로토콜 덤프를 비활성화합니다. 암호화 키 교체 절차에서는 미처리 암호문과 기존 멱등 요청 지문의 호환성을 유지해야 합니다. 접수·Inbox·DLT의 메타데이터 보존 기간, WAL·백업 보존 정책과 키 교체는 운영에서 합의해야 합니다.

## 재시도와 복구

- DB 등 인프라 장애가 지속되면 실패한 Kafka 파티션을 지수 백오프로 일시정지합니다. 다른 파티션은 계속 처리합니다. 초기 30초부터 15분 상한까지 늘리며 레코드를 DLT로 넘기지 않습니다. 브로커 보존 기간 내에 복구해야 합니다. Outbox는 브로커 수락을 받지 못한 행을 다음 조회에서 다시 시도합니다.
- SMTP 연결 거절과 Resend 일시 실패는 Inbox에 다음 시각을 남깁니다. Resend 429에 `Retry-After`가 있으면 초 또는 HTTP 날짜 값을 읽어 지수 백오프와 비교해 더 오래 기다립니다. 최대 시도 횟수와 첫 시도 후 23시간의 상한을 적용합니다. Resend에는 동일 배달 ID를 멱등 키로 보냅니다. 동일한 발신 주소와 템플릿을 유지해야 합니다. [Resend 요청 멱등성](https://resend.com/changelog/idempotency-keys)
- `SENT`는 공급자 수락을 의미하며 Resend 응답 ID를 저장합니다. 확실한 최종 거절은 `FAILED`와 사유 코드를 남깁니다. Resend 401·403과 SMTP 인증 오류는 `PROVIDER_CONFIGURATION`으로 분류하고, `eventId`만 추가한 오류 로그를 경보에 사용합니다. 접수가 불확실한 이전 시도가 없으면 암호문을 유지하고 인증 오류를 시도 한도에서 제외합니다. 링크가 만료되면 종료합니다. 읽을 수 없는 암호문은 `PAYLOAD_UNAVAILABLE` 사유 코드로 종료하고 DLT에는 포인터와 사유만 저장합니다.
- SMTP 타임아웃, 전송 중 프로세스 종료 또는 외부 수락 후 DB 기록 실패는 `SENDING`으로 남을 수 있습니다. 서비스는 자동으로 다시 발송하지 않습니다. 외부 수락 직전의 프로세스 종료 역시 이 상태로 남아 미발송이 될 수 있습니다.

1. DLT의 `topic`, `partition`, `offset`, `eventId`, `reason`으로 원본을 찾습니다. 파싱할 수 없는 ID는 `null`입니다. DLT 발행이 확인되어야 원본 오프셋을 커밋하며, 장애 경계에서 DLT 포인터는 중복될 수 있습니다.
2. `delivery_inbox.event_id`로 상태, `failure_reason`, `provider_id`, `updated_at`을 조회합니다. `SENT`이면 기록된 Resend ID로 공급자에서 상태를 확인합니다. `PROVIDER_CONFIGURATION`이면 발신 도메인·권한·자격 증명 주입을 확인하고 원인을 교정합니다.
3. `SENDING`이면 제공자 운영 로그에서 전송 시각과 멱등 키를 근거로 수락 여부를 확인합니다. 결과를 확정할 수 없으면 재접수를 보류합니다. 미수락이 확인되었거나 `FAILED`의 원인이 해소되면, 호출 서비스에서 새 유효 링크와 새 `Idempotency-Key`로 REST 요청을 제출합니다. 기존 Inbox 상태와 DLT 포인터는 감사에 남깁니다.

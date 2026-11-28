# notification-service

Phase 04에 앞서 이메일 1건을 Kafka로 요청하고 비동기로 발송하는 서비스입니다. Kotlin, Java 25, Spring Boot 4, PostgreSQL을 사용합니다.

## 실행

Java 25 환경에서 `./gradlew build`를 실행합니다. 테스트에는 Docker가 필요합니다. PostgreSQL, Kafka, Mailpit 테스트 인스턴스는 Testcontainers가 시작합니다. Windows에서는 `gradlew.bat build`를 사용합니다.

| 설정 (환경 변수) | 값 |
|---|---|
| `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` | 서비스 전용 PostgreSQL 연결 |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | Kafka 브로커 |
| `NOTIFICATION_REQUEST_TOPIC`, `NOTIFICATION_REQUEST_TYPE` | 생산자와 합의한 요청 토픽과 이벤트 타입 |
| `NOTIFICATION_CONSUMER_GROUP`, `NOTIFICATION_DLT_TOPIC` | 소비자 그룹 및 별도로 생성한 DLT |
| `NOTIFICATION_PAYLOAD_KEY` | 생산자와 공유하는 32바이트 AES 키의 표준 Base64, Secret으로 주입 |
| `NOTIFICATION_MAX_ATTEMPTS`, `NOTIFICATION_RETRY_DELAY_MS` | 총 제공자 호출 상한 1–10, 재시도 대기 0–30,000ms. 개발 기본값 3회, 1,000ms |
| `NOTIFICATION_FROM` | 발신 주소 |
| `NOTIFICATION_PROVIDER` | 로컬과 CI는 `smtp`, 운영은 `resend` |
| `SPRING_MAIL_HOST`, `SPRING_MAIL_PORT` | SMTP 모드에서 Mailpit 호스트 및 SMTP 포트 |
| `NOTIFICATION_RESEND_ENDPOINT` | 운영 HTTPS 이메일 발송 URL `https://api.resend.com/emails` |
| `NOTIFICATION_RESEND_API_KEY` | 발송 권한을 제한한 Resend 키, Secret으로 주입 |

운영에서는 Resend에서 승인된 발신 도메인의 검증을 마치고 해당 도메인의 주소를 `NOTIFICATION_FROM`으로 지정합니다. API 키와 payload 키는 서비스 Secret으로 주입하고 HTTP 본문, 헤더, SMTP 프로토콜 덤프를 활성화하지 않습니다. 브로커는 SASL_SSL과 요청 토픽 읽기, 소비자 그룹 사용, DLT 쓰기에 필요한 ACL만 부여합니다. 토픽은 운영 인프라가 미리 생성합니다. 이 PR은 Resend 로컬 모의 서버로만 시험합니다. [Resend 요청 멱등성](https://resend.com/changelog/idempotency-keys)

## Kafka 요청 초안

공통 규약은 structured CloudEvents 1.0, 소문자 UUIDv7 이벤트 ID, 집계 UUIDv7 Kafka 키와 `partitionkey`, 집계 UUID를 끝에 포함한 `subject`를 사용합니다. 생산자는 공통 봉투의 `source`, UTC `time`, `datacontenttype`, `dataschema` 및 content-type 헤더도 채웁니다. 소비자는 구성한 이벤트 타입만 처리합니다.

`data`에는 AES-256-GCM의 표준 Base64 `nonce`와 `ciphertext`를 넣습니다. nonce는 동일 키로 암호화할 때마다 생성한 신규 12바이트 값입니다. AAD는 봉투 `id`의 UTF-8 바이트입니다. ciphertext는 암호문 다음 16바이트 인증 태그가 붙은 결과입니다. 암호화할 UTF-8 JSON은 `recipient`, `subject`, `text`, UTC `expiresAt` 문자열을 담습니다. 만료를 지난 요청은 폐기 대상으로 표시합니다. 생산자는 같은 논리 요청의 재발행에도 동일 이벤트 ID를 유지합니다. 키 교체 시 이전 키로 암호화한 요청을 먼저 소진하거나 별도 마이그레이션 절차를 마련해야 합니다.

요청 타입·토픽과 DLT 명명, 생산자 및 암호화 포맷은 합의가 필요한 값입니다. 기존 REST 접수 계약의 연결과 결과 이벤트 발행은 후속 통합 항목입니다.

## 재시도와 복구

Inbox가 이벤트 ID와 시도 횟수를 보존합니다. PostgreSQL의 조건부 갱신으로 한 워커만 `READY → SENDING` 전이를 얻습니다. 발송 수락 뒤 `SENT`를 기록하고 이후 같은 ID는 건너뜁니다. SMTP 연결 거절과 Resend 429·5xx·네트워크 실패는 `READY`로 되돌립니다. 재시도는 횟수 상한 및 Inbox 최초 등록 후 23시간 이내로 제한합니다. Resend 호출에는 이벤트 ID를 `Idempotency-Key`로 전달하며 제공자의 24시간 멱등성 기간 안에서 동일 요청을 재시도합니다.

SMTP 타임아웃, 서비스 재시작, 외부 수락 직후 DB 장애는 실제 전달 여부를 알 수 없는 경우입니다. 이 경우 `SENDING`을 다시 발송하지 않습니다. SMTP에서 외부 수락과 DB 기록을 원자적으로 묶을 방법이 없어 중복 방지를 우선합니다. 따라서 실제로 발송하기 직전에 프로세스가 중단된 경우에도 미발송으로 남을 수 있습니다. 운영자는 공급자 측 수락 여부를 확인한 후 별도 복구 절차를 결정해야 합니다. DLT에는 원본 파티션과 오프셋만 적으며 DLT 전송 확인 뒤 원본 오프셋을 커밋합니다. 브로커/커밋 장애에서 같은 DLT 포인터가 다시 생길 수 있습니다. Inbox 행의 보존 기간은 재처리 가능 기간 이상이어야 합니다.

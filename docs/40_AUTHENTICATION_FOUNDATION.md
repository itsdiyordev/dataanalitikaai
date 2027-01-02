# Authentication Foundation (TASK 1.8)

> **Статус:** Реализован фундамент аутентификации в модуле `apps/api/src/autonomous_data_analyst/modules/identity/` (`BCM-01`, `OD-002` / `ADR-002`).
> **Область:** Регистрация, вход, короткоживущие access JWT, хешированные refresh-токены с атомарной ротацией и обнаружением reuse, session-bound CSRF, Origin-проверка, Redis rate limiting, переиспользуемая зависимость `get_current_user`.
> **Вне области (отложено):** Workspace / RBAC (`TASK 1.9`), Base Audit (`TASK 1.10`), DuckDB sandbox (`TASK 1.11`), фронтенд-страницы login/register, email verification, сброс пароля, MFA, OIDC/SSO провайдеры.

---

## 1. Архитектура модуля (`modules/identity/`)

| Файл | Ответственность |
|---|---|
| `models.py` | SQLAlchemy ORM: `User` (`users`), `RefreshToken` (`refresh_tokens`) |
| `ports.py` | Протоколы (OIDC-ready): `AuthProvider`, `PasswordHasher`, `AccessTokenService`, `RateLimiter`, `AccessTokenClaims`, `AuthenticatedUser` |
| `errors.py` | Доменные ошибки со стабильными кодами (`INVALID_CREDENTIALS`, `INVALID_TOKEN`, `TOKEN_EXPIRED`, `INVALID_REFRESH_TOKEN`, `EMAIL_ALREADY_EXISTS`, `PASSWORD_POLICY_VIOLATION`, `INVALID_ORIGIN`, `CSRF_VALIDATION_FAILED`, `AUTH_RATE_LIMITED`, `AUTH_NOT_CONFIGURED`) |
| `passwords.py` | `Argon2idPasswordHasher` (`argon2-cffi==25.1.0`, `Type.ID`, `asyncio.to_thread`, dummy verify, rehash check) |
| `tokens.py` | `JWTService` (`PyJWT==2.15.1`), `LocalAuthProvider`, `normalize_email()`, `generate_opaque_token()`, `hash_token_sha256()` |
| `csrf.py` | Точная проверка `Origin`, constant-time double-submit + server-binding CSRF, установка/очистка cookies |
| `rate_limit.py` | `RedisRateLimiter` (атомарный Lua `INCR` + `PEXPIRE`, SHA-256 ключи без сырых email/IP) |
| `repository.py` | `UserRepository`, `RefreshTokenRepository` (`SELECT ... FOR UPDATE`, отзыв семьи) |
| `service.py` | `AuthService` (транзакции ротации, replay revocation commit, логирование без секретов) |
| `dependencies.py` | FastAPI DI (`get_auth_service`, переиспользуемый `get_current_user` → `AuthenticatedUser`) |
| `router.py` | Тонкий REST-транспорт `/api/v1/auth/{register,login,refresh,logout,me}` |

**Миграция Alembic:** `0002_create_identity_auth_tables` (цепочка: `0001_create_outbox_events` → `0002_create_identity_auth_tables`, обратима без затрагивания `outbox_events`).

---

## 2. Безопасность паролей и бенчмарк Argon2id

- **Алгоритм:** `Argon2id` (`argon2-cffi`, `Type.ID`), уникальная случайная соль `16` байт, длина хеша `32` байта.
- **Параметры (минимум OWASP):** `memory_cost=19456` KiB (19 MiB), `time_cost=2`, `parallelism=1`.
- **Измеренная задержка (локально, Python 3.12.16, Windows):**
  - `hash`: **~16.98 ms** (среднее по 5 прогонам)
  - `verify`: **~16.85 ms** (среднее по 5 прогонам)
  - Все вызовы вынесены в `asyncio.to_thread`, чтобы не блокировать event loop FastAPI.
- **Политика пароля:**
  - Нормализация: **NFKC** (без удаления пробелов и без тихого усечения).
  - Длина: минимум **15** символов, максимум **256** символов (поддержка Unicode и пробелов; без произвольных требований к классам символов).
  - На проверке входа для неизвестного email выполняется `verify_dummy()` для снижения разницы во времени ответа.
  - Проверка `needs_rehash()` автоматически обновляет хеш при усилении параметров.
  - База скомпрометированных паролей (HIBP/k-anonymity) **не** реализована в TASK 1.8 (не заявляется соответствие полному NIST 800-63B).

---

## 3. Access JWT (`JWTService`)

- **Алгоритм:** явный allowlist (по умолчанию `HS256`; отклоняются `alg=none`, подмена алгоритма, неверная подпись).
- **Ключ:** `JWT_SIGNING_KEY` (`SecretStr`, минимум 32 байта). В `production` отсутствие или placeholder-ключ (`change_me`/`placeholder`) **блокирует старт** приложения (fail-closed).
- **Обязательные claims:** `iss`, `aud`, `sub` (User UUID), `jti` (уникальный UUID hex), `typ` (`"access"`), `prv` (`"local"`), `iat`, `exp`.
- **TTL по умолчанию:** **10 минут** (`600` секунд).
- Refresh-токен или любой токен с `typ != "access"` отклоняется.

---

## 4. Refresh-токены, атомарная ротация и replay detection

- **Энтропия и хранение:** `secrets.token_urlsafe(32)` (256 бит); в PostgreSQL хранится **только** hex SHA-256 (`token_hash`, `UNIQUE`).
- **Модель семьи (`family_id`):** фиксированный `family_expires_at` (по умолчанию **30 дней**) + `expires_at` (idle TTL **7 дней**, ограниченный `min(now + idle_ttl, family_expires_at)`). Скользящая бесконечная сессия невозможна.
- **Атомарная ротация:** `SELECT ... WHERE token_hash = :h FOR UPDATE` в транзакции PostgreSQL; старая строка помечается `consumed_at` + `replaced_by_id`, создается новая строка с тем же `family_id`, выполняется `session.commit()`.
- **Обнаружение reuse/replay:** повторное предъявление уже использованного или отозванного токена **немедленно отзывает всю семью** (`revoked_at`, `revocation_reason='replay_detected'`), **коммитит отзыв** и возвращает `401 INVALID_REFRESH_TOKEN`. Несвязанные сессии (другие `family_id`) того же пользователя остаются валидными.
- **Конкурентный refresh:** второй параллельный запрос ждет блокировку `FOR UPDATE`, видит `consumed_at IS NOT NULL`, запускает replay detection и отзывает всю семью, включая только что выпущенный токен-потомок первого запроса.

---

## 5. Browser Cookies, Origin и CSRF

- **`ada_refresh_token`:** `HttpOnly=True`, `Secure=settings.auth_cookie_secure` (в `production` принудительно `True`), `SameSite=lax` (настраивается), `Path=/api/v1/auth`, без `Domain` (host-only).
- **`ada_csrf_token`:** `HttpOnly=False` (для чтения JS и отправки в `X-CSRF-Token`), те же `Secure`, `SameSite`, `Path`, без `Domain`.
- На `/refresh` (и `/logout` при наличии refresh-cookie) проверяются **три** уровня:
  1. точное совпадение заголовка `Origin` с `API_CORS_ORIGINS` (при `AUTH_REQUIRE_ORIGIN_HEADER=true` отсутствие `Origin` отклоняется с `403`);
  2. совпадение `X-CSRF-Token` и cookie `ada_csrf_token` (`hmac.compare_digest`);
  3. совпадение SHA-256(`X-CSRF-Token`) с `refresh_tokens.csrf_token_hash` на сервере (`hmac.compare_digest`).
- CORS `allow_headers` дополнен `X-CSRF-Token`; wildcard `*` при `allow_credentials=true` запрещен в `Settings`.

---

## 6. Redis Rate Limiting

- Атомарный Lua-скрипт (`INCR` + `PEXPIRE` на первом попадании) поверх существующего `RedisManager`.
- Ключи: `ada:rl:<bucket>:<sha256>` (сырые email и IP в Redis **не** хранятся).
- Лимиты по умолчанию (окно `300` с): `login` — `20`/IP и `10`/account; `register` — `10`/IP.
- При недоступности Redis: по умолчанию **`fail-closed` (`503`)** в `production` (настраивается через `AUTH_RATE_LIMIT_FAIL_CLOSED`).

---

## 7. REST API Контракт (`/api/v1/auth`)

| Метод и путь | Назначение | Коды ответа |
|---|---|---|
| `POST /api/v1/auth/register` | Регистрация (`email`, `password`, `locale`); `email_verified=false` | `201`, `409`, `422`, `429` |
| `POST /api/v1/auth/login` | Вход; access JWT в теле, refresh+CSRF в cookies | `200`, `401` (нейтральная ошибка), `429` |
| `POST /api/v1/auth/refresh` | Проверка Origin+CSRF, атомарная ротация, replay detection | `200`, `401`, `403` |
| `POST /api/v1/auth/logout` | Идемпотентный отзыв семьи и очистка cookies | `200`, `403` |
| `GET /api/v1/auth/me` | Текущий активный пользователь через `get_current_user` | `200`, `401` |

*Примечание по трассируемости к `docs/22`:* в TASK 1.8 реализован `GET /api/v1/auth/me` (по ТЗ задачи); расширенный модуль `BCM-02` (`/api/v1/users/*`) остается отложенным.

---

## 8. Переменные окружения (`apps/api/.env.example`)

`JWT_SIGNING_KEY`, `JWT_ALGORITHM`, `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_ACCESS_TTL_SECONDS`, `REFRESH_TOKEN_IDLE_TTL_SECONDS`, `REFRESH_TOKEN_ABSOLUTE_TTL_SECONDS`, `AUTH_COOKIE_SECURE`, `AUTH_COOKIE_SAMESITE`, `AUTH_COOKIE_PATH`, `AUTH_REFRESH_COOKIE_NAME`, `AUTH_CSRF_COOKIE_NAME`, `AUTH_CSRF_HEADER_NAME`, `AUTH_REQUIRE_ORIGIN_HEADER`, `AUTH_ARGON2_MEMORY_COST_KIB`, `AUTH_ARGON2_TIME_COST`, `AUTH_ARGON2_PARALLELISM`, `AUTH_PASSWORD_MIN_LENGTH`, `AUTH_PASSWORD_MAX_LENGTH`, `AUTH_RATE_LIMIT_WINDOW_SECONDS`, `AUTH_LOGIN_RATE_LIMIT_PER_IP`, `AUTH_LOGIN_RATE_LIMIT_PER_ACCOUNT`, `AUTH_REGISTER_RATE_LIMIT_PER_IP`, `AUTH_RATE_LIMIT_FAIL_CLOSED`.

**Граница секретов:** эти переменные передаются **только** в `apps/api`. В `workers/taskiq_worker`, `workers/outbox_dispatcher` и `workers/analytics_worker` они не передаются.

---

## 9. Известные ограничения и отложенные задачи

- Нет подтверждения email (`email_verified` всегда `false`), нет сброса пароля, MFA, OIDC/SAML SSO.
- Нет базы скомпрометированных паролей (HIBP).
- Нет `WorkspaceContext` / членства / RBAC (`TASK 1.9`).
- Логи безопасности `modules/identity` не заменяют tamper-evident аудит (`TASK 1.10`).
- За прокси в production потребуется доверенное извлечение реального клиентского IP (сейчас используется `request.client.host`).
- `HS256` используется для монолитного API; для будущих внешних сервисов/OIDC интерфейс `AccessTokenService` позволяет перейти на `RS256`/`ES256` + JWKS без изменения роутов.

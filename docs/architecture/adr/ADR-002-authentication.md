# ADR-002: Стратегия аутентификации (Application-Managed Auth + OIDC-ready)

| Поле | Значение |
|---|---|
| **ID** | `ADR-002` |
| **Связанное открытое решение** | `OD-002` |
| **Статус** | **ACCEPTED** |
| **Орган утверждения** | Project Owner |
| **Дата утверждения** | 2026-12-25 |
| **Запись об утверждении** | Явное утверждение Project Owner в Task 0.3 ([15_OWNER_DECISIONS_AND_SIGNOFF.md](../../15_OWNER_DECISIONS_AND_SIGNOFF.md)) |
| **Область утверждения** | Application-managed auth (Argon2id, short-lived access JWT, hashed refresh tokens, refresh token rotation, OIDC-ready) |
| **Отложенные решения** | Enterprise SSO / MFA (`FR-007`, Phase 4–6) |
| **Автор предложения** | CTO / Principal Software Architect |

---

## 1. Контекст (Context)
Платформе с Phase 1 необходима надежная аутентификация (`MOD-02`) и привязка всех ресурсов к `workspace_id` (`MOD-29`). В Phase 4–6 потребуются MFA и корпоративный SSO (OIDC/SAML).

## 2. Проблема (Problem)
Нужно выбрать подход для старта: собственная реализация auth на базе проверенных библиотек либо немедленная интеграция внешнего IdP (Keycloak/Auth0/Clerk/Supabase Auth), избежав как vendor lock-in и лишней инфраструктуры, так и самописной криптографии.

## 3. Рассмотренные варианты (Options Considered)
1. **Вариант A — Application-managed auth в FastAPI** (проверенные библиотеки: `argon2-cffi`, JWT-библиотека, ротация refresh-токенов в PostgreSQL) за чистым интерфейсом `AuthProvider` для будущей совместимости с OIDC.
2. **Вариант B — Self-hosted Keycloak:** мощный OIDC/SAML, но тяжелый операционно (JVM, отдельная БД, сложная настройка для MVP).
3. **Вариант C — Управляемый облачный IdP (Auth0 / Clerk / Supabase Auth):** быстрый старт MFA/SSO, но внешний vendor lock-in, затраты и привязка к стороннему облаку на раннем этапе.

## 4. Предлагаемое решение (Proposed Decision)
Использовать **Вариант A (Application-Managed Authentication)** для MVP с четким разделением от будущего enterprise SSO:
- Хеширование паролей: **Argon2id** через поддерживаемую и протестированную библиотеку (без собственной криптографии).
- **Короткоживущие access JWT** + **refresh token rotation**.
- **Хранение refresh-токенов только в виде хешей** в PostgreSQL с возможностью немедленного отзыва сессии и выявления повторного использования токена.
- Безопасная передача через `HttpOnly`, `Secure` (в prod), `SameSite` cookies (плюс CSRF-защита) либо эквивалентный защищенный механизм сессии.
- Строгие серверные проверки авторизации на каждом защищенном endpoint (`deny-by-default`).
- Никаких секретов в исходном коде (конфигурация только через env / secret manager).
- Модель пользователя хранит внешнюю привязку (`auth_provider`, `external_subject_id`), сохраняя архитектурную совместимость с будущими **OIDC**-провайдерами (Phase 4–6).

## 5. Инженерное обоснование (Engineering Rationale)
- Минимальный стек в Docker Compose на Phase 1 (нет лишнего JVM-сервиса Keycloak).
- Полный контроль над сессиями, отзывом, аудитом и миграцией в корпоративный OIDC позже.
- Четкое разделение: **MVP Basic Auth** (`FR-004`–`FR-006`) ≠ **Enterprise SSO/MFA** (`FR-007`, Phase 4–6).

## 6. Последствия (Consequences)
- **Плюсы:** нет vendor lock-in, простое локальное тестирование, прозрачный аудит.
- **Минусы:** команда несет ответственность за корректную интеграцию библиотек, ротацию ключей подписи JWT, защиту от CSRF/brute-force и последующую реализацию reset/MFA (Phase 4).

## 7. Влияние на безопасность (Security Implications)
Обязательные меры: Argon2id, запрет кастомной криптографии, короткий TTL access JWT, обнаружение reuse refresh-токена, rate limiting, отсутствие user enumeration, security regression тесты на все auth-сценарии (`SEC-001`–`SEC-004`).

## 8. Отклоненные альтернативы (Alternatives Rejected)
- **Keycloak на старте:** отклонен из-за избыточной операционной сложности для MVP (`NG-01`).
- **Облачный SaaS IdP как единственная основа:** отложен до подтверждения требований по enterprise SSO/SLA.

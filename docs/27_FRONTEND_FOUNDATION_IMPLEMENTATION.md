# Реализация фундамента Frontend (Frontend Foundation Implementation)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `27_FRONTEND_FOUNDATION_IMPLEMENTATION.md` |
| **Задача** | TASK 1.4 — Frontend Foundation Implementation |
| **Расположение** | `apps/web/` (`@autonomous-data-analyst/web`) |
| **Версия пакета** | `0.1.0` |
| **Стек** | Next.js `16.5.3` (App Router, Turbopack), React `19.3.1`, TypeScript `5.9.3`, Tailwind CSS `4.3.5`, shadcn/ui (New York), `next-intl` `4.17.5`, `next-themes` `0.4.6`, Vitest `5.1.2`, Playwright `1.66.1` |
| **Статус** | Фундамент реализован и проверен; аутентификация, загрузка датасетов, DuckDB, ECharts и AI-чат **не** реализованы |

---

## 1. Архитектура и пакеты

- **Workspace:** корневой `package.json` (`packageManager: "pnpm@12.31.0"`) + `pnpm-workspace.yaml` (`packages: ["apps/web"]`) + единый корневой `pnpm-lock.yaml` (дублирующего lockfile внутри `apps/web/` нет).
- **Разрешение native build scripts (pnpm v12):** явно одобрены `@parcel/watcher` и `@swc/core` (`pnpm.cmd approve-builds`).
- **Node.js совместимость:** проверено на `Node.js v26.15.1` и `pnpm 12.31.0` — установка, `typecheck`, `lint`, `Vitest`, `next build`, `next dev --turbopack` и `Playwright` прошли без ошибок.
- **Выравнивание peer dependencies:** `eslint` зафиксирован на `9.39.5` (`^9`), `typescript` на `5.9.3` (`<6.1.0`) под требования `eslint-config-next@16.5.3` (`pnpm.cmd peers check` → `No peer dependency issues found`).

### Версии ключевых пакетов (`apps/web/package.json`)
- **Runtime:** `next` `^16.5.3`, `react` `^19.3.1`, `react-dom` `^19.3.1`, `next-intl` `^4.17.5`, `next-themes` `^0.4.6`, `lucide-react` `^1.98.0`, `radix-ui` `^1.10.1`, `class-variance-authority` `^0.7.1`, `clsx` `^2.1.1`, `tailwind-merge` `^3.7.3`.
- **Dev:** `typescript` `^5.9.3`, `tailwindcss` `^4.3.5`, `@tailwindcss/postcss` `^4.3.5`, `tw-animate-css` `^1.5.0`, `eslint` `^9.39.5`, `eslint-config-next` `^16.5.3`, `vitest` `^5.1.2`, `@vitejs/plugin-react` `^6.4.0`, `jsdom` `^31.3.0`, `@testing-library/react` `^16.3.3`, `@testing-library/jest-dom` `^8.0.0`, `@playwright/test` `^1.66.1`.
- **Намеренно НЕ добавлены:** Apache ECharts (позже), Redux/Zustand/TanStack Query, SDK аутентификации или LLM.

---

## 2. Команды разработки и проверок (PowerShell, из корня репозитория)

При блокировке `.ps1`-скриптов политикой выполнения PowerShell используйте `pnpm.cmd`:

```powershell
pnpm.cmd install
pnpm.cmd dev
pnpm.cmd build
pnpm.cmd start
pnpm.cmd lint
pnpm.cmd typecheck
pnpm.cmd test
pnpm.cmd test:e2e
```

Для первого запуска E2E в новой среде: `pnpm.cmd --filter @autonomous-data-analyst/web exec playwright install chromium`.

---

## 3. Маршруты приложения (Next.js 16 App Router)

Локализация использует конвенцию **Next.js 16 `src/proxy.ts`** (вместо устаревшего `middleware.ts`):
- `/` → редирект на `/en/dashboard` (`defaultLocale = "en"`).
- `/en/dashboard`, `/ru/dashboard` — обзор рабочего пространства (empty onboarding, без выдуманных метрик).
- `/en/datasets`, `/ru/datasets` — заглушка раздела датасетов (`Planned · M1`).
- `/en/analysis`, `/ru/analysis` — заглушка рабочего пространства анализа (`Planned · M2`).
- `/en/reports`, `/ru/reports` — заглушка отчетов (`Planned · Phase 5`).
- `/en/settings`, `/ru/settings` — рабочие настройки темы и языка + карточка отложенных настроек.
- Границы: `loading.tsx`, `error.tsx`, `not-found.tsx`.

---

## 4. Дизайн-система, Tailwind CSS 4 и shadcn/ui

- **CSS-токены (OKLCH):** `src/app/globals.css` (`background`, `surface`, `surface-elevated`, `primary`, `secondary`, `muted`, `accent`, `destructive`, `success`, `warning`, `border`, `input`, `ring`, `sidebar-*`) для светлой и темной тем.
- **Шрифты:** системный sans/mono стек без удаленной загрузки шрифтов на этапе сборки.
- **shadcn/ui (`components.json`, стиль `new-york`, `neutral`, `lucide`):** 11 базовых примитивов в `src/components/ui/`: `Button`, `Card`, `Badge`, `Separator`, `Skeleton`, `Tooltip`, `DropdownMenu`, `Sheet`, `Avatar`, `Input`, `Label`.
- **Компоненты оболочки (`src/components/layout/`):** `AppShell`, `AppSidebar` (desktop + mobile `Sheet`), `AppTopbar`, `PageHeader`, `LanguageSwitcher`, `ThemeSwitcher`, `ThemeProvider`, `StateViews` (`EmptyState`, `ComingSoonState`, `ErrorState`, `ApiUnavailableState`, `NetworkErrorState`, `UnauthorizedState`, `PageLoadingSkeleton`).

---

## 5. Тема и локализация (`ADR-006`)

- **Тема (`next-themes`):** `light` / `dark` / `system`, сохранение в `localStorage` (`ada-theme`), отсутствие hydration mismatch (`useSyncExternalStore` без каскадных рендеров `useEffect`).
- **Локализация (`next-intl`):** словари `src/messages/en/common.json` и `src/messages/ru/common.json` (структурное равенство ключей проверяется unit-тестом). Переключатель сохраняет текущий маршрут. Атрибут `<html lang={locale}>` и локализованные `metadata`.

---

## 6. Фундамент API-клиента (`src/lib/api/`)

- Конфигурация через `NEXT_PUBLIC_API_BASE_URL` (по умолчанию `http://localhost:8000/api/v1`; шаблон в [apps/web/.env.example](../apps/web/.env.example)).
- Соответствует `ErrorEnvelope` из [22_API_AND_INTERNAL_CONTRACTS.md](./22_API_AND_INTERNAL_CONTRACTS.md) и FastAPI backend (`TASK 1.3`).
- Поддержка таймаута, `AbortSignal`, заголовка `X-Request-Id`, безопасного парсинга JSON, централизованной обработки сетевых ошибок (`NETWORK_ERROR`, `REQUEST_TIMEOUT`, `REQUEST_ABORTED`, `INVALID_RESPONSE`).
- **Аутентификация/cookies/refresh-токены** намеренно не реализованы до задачи Auth.

---

## 7. Доступность и адаптивность

- Клавиатурная навигация, видимый фокус (`:focus-visible`), семантические заголовки, ARIA-подписи кнопок и навигации, `prefers-reduced-motion`, адаптивный мобильный `Sheet` для навигации (`390×844` проверено в Playwright).

---

## 8. Тестирование

- **Vitest (`tests/unit/`):** unit-тесты `apiClient` (6 тестов) и `StateViews` / `PageHeader` / паритета ключей i18n EN↔RU (3 теста).
- **Playwright (`tests/e2e/foundation.spec.ts`):** 5 E2E smoke-тестов на Chromium (редирект `/ → /en/dashboard` без console errors, переключение EN→RU с сохранением маршрута, навигация, персистентность темы, мобильное меню `Sheet`).

---

## 9. Известные ограничения и будущие точки интеграции

- `eslint@9.39.5` помечен pnpm как deprecated (зафиксирован на 9.x ради совместимости с `eslint-plugin-*` из `eslint-config-next@16.5.3`).
- Поле поиска в topbar и профиль/аватар — явные заглушки без аутентификации.
- Будущая интеграция: Auth UI (`FEM-01`), реальные экраны Dashboard/Datasets (`M1`), Analysis Workspace + `ChartSpec` / Apache ECharts (`M2`, `FEM-06`–`FEM-12`), Reports (`Phase 5`).

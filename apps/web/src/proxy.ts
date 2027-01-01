import createMiddleware from "next-intl/middleware";
import { routing } from "./lib/i18n/routing";

// Next.js 16 proxy convention (replaces deprecated middleware.ts).
export const proxy = createMiddleware(routing);

export const config = {
  matcher: ["/((?!api|_next|_vercel|.*\\..*).*)"],
};

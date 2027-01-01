"use client";

import * as React from "react";
import { CheckIcon, GlobeIcon, LaptopIcon, MoonIcon, SunIcon } from "lucide-react";
import { useLocale, useTranslations } from "next-intl";
import { useTheme } from "next-themes";

import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { usePathname, useRouter } from "@/lib/i18n/navigation";
import { locales, type AppLocale } from "@/lib/i18n/routing";

const emptySubscribe = () => () => {};

export function SettingsControls() {
  const t = useTranslations();
  const locale = useLocale() as AppLocale;
  const router = useRouter();
  const pathname = usePathname();
  const { theme, setTheme } = useTheme();
  const mounted = React.useSyncExternalStore(
    emptySubscribe,
    () => true,
    () => false,
  );

  const themeOptions: Array<{
    value: "light" | "dark" | "system";
    icon: React.ComponentType<{ className?: string }>;
  }> = [
    { value: "light", icon: SunIcon },
    { value: "dark", icon: MoonIcon },
    { value: "system", icon: LaptopIcon },
  ];

  return (
    <div className="grid gap-4 md:grid-cols-2">
      <Card className="bg-surface">
        <CardHeader>
          <CardTitle className="text-base">{t("settings.appearanceTitle")}</CardTitle>
          <CardDescription>{t("settings.appearanceDescription")}</CardDescription>
        </CardHeader>
        <CardContent className="flex flex-wrap gap-2">
          {themeOptions.map(({ value, icon: Icon }) => {
            const active = mounted && theme === value;
            return (
              <Button
                key={value}
                variant={active ? "default" : "outline"}
                size="sm"
                onClick={() => setTheme(value)}
                aria-pressed={active}
                data-testid={`settings-theme-${value}`}
              >
                <Icon className="size-4" />
                <span>{t(`theme.${value}`)}</span>
              </Button>
            );
          })}
        </CardContent>
      </Card>

      <Card className="bg-surface">
        <CardHeader>
          <CardTitle className="text-base">{t("settings.languageTitle")}</CardTitle>
          <CardDescription>{t("settings.languageDescription")}</CardDescription>
        </CardHeader>
        <CardContent className="flex flex-wrap gap-2">
          {locales.map((item) => {
            const active = item === locale;
            return (
              <Button
                key={item}
                variant={active ? "default" : "outline"}
                size="sm"
                onClick={() => {
                  if (!active) router.replace(pathname, { locale: item });
                }}
                aria-pressed={active}
                data-testid={`settings-lang-${item}`}
              >
                <GlobeIcon className="size-4" />
                <span>{t(`language.${item}`)}</span>
                {active ? <CheckIcon className="size-3.5" /> : null}
              </Button>
            );
          })}
        </CardContent>
      </Card>
    </div>
  );
}

"use client";

import * as React from "react";
import { LaptopIcon, MoonIcon, SunIcon } from "lucide-react";
import { useTranslations } from "next-intl";
import { useTheme } from "next-themes";

import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

const emptySubscribe = () => () => {};

export function ThemeSwitcher() {
  const t = useTranslations();
  const { theme, setTheme } = useTheme();
  const mounted = React.useSyncExternalStore(
    emptySubscribe,
    () => true,
    () => false,
  );

  const icon = !mounted ? (
    <SunIcon className="size-4" />
  ) : theme === "dark" ? (
    <MoonIcon className="size-4" />
  ) : theme === "light" ? (
    <SunIcon className="size-4" />
  ) : (
    <LaptopIcon className="size-4" />
  );

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          aria-label={t("topbar.themeLabel")}
          data-testid="theme-switcher"
        >
          {icon}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <DropdownMenuItem onSelect={() => setTheme("light")} data-testid="theme-option-light">
          <SunIcon className="size-4" />
          <span>{t("theme.light")}</span>
        </DropdownMenuItem>
        <DropdownMenuItem onSelect={() => setTheme("dark")} data-testid="theme-option-dark">
          <MoonIcon className="size-4" />
          <span>{t("theme.dark")}</span>
        </DropdownMenuItem>
        <DropdownMenuItem onSelect={() => setTheme("system")} data-testid="theme-option-system">
          <LaptopIcon className="size-4" />
          <span>{t("theme.system")}</span>
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

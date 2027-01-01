"use client";

import * as React from "react";
import { MenuIcon, SearchIcon } from "lucide-react";
import { useTranslations } from "next-intl";

import { Avatar, AvatarFallback } from "@/components/ui/avatar";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { usePathname } from "@/lib/i18n/navigation";

import { NAV_ITEMS } from "./AppSidebar";
import { LanguageSwitcher } from "./LanguageSwitcher";
import { ThemeSwitcher } from "./ThemeSwitcher";

export function AppTopbar({ onOpenMobileMenu }: { onOpenMobileMenu: () => void }) {
  const t = useTranslations();
  const pathname = usePathname();
  const activeItem = NAV_ITEMS.find(
    (item) => pathname === item.href || pathname.startsWith(`${item.href}/`),
  );
  const currentTitle = activeItem ? t(`nav.${activeItem.key}`) : t("brand.name");

  return (
    <header className="sticky top-0 z-30 flex h-14 items-center justify-between gap-4 border-b border-border bg-surface/95 px-4 backdrop-blur supports-[backdrop-filter]:bg-surface/80 sm:px-6">
      <div className="flex min-w-0 items-center gap-3">
        <Button
          variant="ghost"
          size="icon"
          className="lg:hidden"
          onClick={onOpenMobileMenu}
          aria-label={t("nav.openMenu")}
          data-testid="mobile-menu-trigger"
        >
          <MenuIcon className="size-5" />
        </Button>
        <nav aria-label={t("nav.breadcrumbLabel")} className="min-w-0">
          <ol className="flex items-center gap-2 text-sm">
            <li className="hidden text-muted-foreground sm:inline">{t("brand.subtitle")}</li>
            <li className="hidden text-muted-foreground sm:inline" aria-hidden="true">
              /
            </li>
            <li className="truncate font-medium text-foreground">{currentTitle}</li>
          </ol>
        </nav>
      </div>

      <div className="flex items-center gap-2">
        <div className="relative hidden w-60 md:block">
          <SearchIcon
            className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground"
            aria-hidden="true"
          />
          <Input
            type="search"
            disabled
            aria-label={t("topbar.searchLabel")}
            placeholder={t("topbar.searchPlaceholder")}
            className="h-8 pl-8 text-xs"
          />
        </div>
        <LanguageSwitcher />
        <ThemeSwitcher />
        <Tooltip>
          <TooltipTrigger asChild>
            <button
              type="button"
              aria-label={t("topbar.avatarLabel")}
              className="rounded-full focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
            >
              <Avatar className="size-8">
                <AvatarFallback>{t("topbar.avatarFallback")}</AvatarFallback>
              </Avatar>
            </button>
          </TooltipTrigger>
          <TooltipContent align="end">{t("topbar.guestNote")}</TooltipContent>
        </Tooltip>
      </div>
    </header>
  );
}

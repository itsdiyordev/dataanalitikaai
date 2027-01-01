"use client";

import * as React from "react";
import {
  BarChart3Icon,
  DatabaseIcon,
  FileTextIcon,
  LayoutDashboardIcon,
  SettingsIcon,
  SparklesIcon,
} from "lucide-react";
import { useTranslations } from "next-intl";

import { Badge } from "@/components/ui/badge";
import { Separator } from "@/components/ui/separator";
import { Link, usePathname } from "@/lib/i18n/navigation";
import { cn } from "@/lib/utils";

interface NavItem {
  key: "dashboard" | "datasets" | "analysis" | "reports" | "settings";
  href: string;
  icon: React.ComponentType<{ className?: string }>;
  badgeKey?: "plannedM1" | "plannedM2" | "plannedPhase5";
}

export const NAV_ITEMS: readonly NavItem[] = [
  { key: "dashboard", href: "/dashboard", icon: LayoutDashboardIcon },
  { key: "datasets", href: "/datasets", icon: DatabaseIcon, badgeKey: "plannedM1" },
  { key: "analysis", href: "/analysis", icon: SparklesIcon, badgeKey: "plannedM2" },
  { key: "reports", href: "/reports", icon: FileTextIcon, badgeKey: "plannedPhase5" },
  { key: "settings", href: "/settings", icon: SettingsIcon },
];

export function SidebarBrand() {
  const t = useTranslations("brand");
  return (
    <Link
      href="/dashboard"
      className="flex items-center gap-2.5 px-3 py-2 text-sidebar-foreground transition-opacity hover:opacity-85"
    >
      <div className="flex size-8 items-center justify-center rounded-lg border border-border bg-surface text-foreground shadow-xs">
        <BarChart3Icon className="size-4" />
      </div>
      <div className="flex flex-col leading-tight">
        <span className="text-sm font-semibold tracking-tight">{t("name")}</span>
        <span className="text-[11px] text-muted-foreground">{t("subtitle")}</span>
      </div>
    </Link>
  );
}

export function SidebarNav({ onNavigate }: { onNavigate?: () => void }) {
  const t = useTranslations();
  const pathname = usePathname();

  return (
    <nav aria-label={t("nav.sidebarLabel")} className="flex flex-1 flex-col gap-1 px-2 py-3">
      {NAV_ITEMS.map((item) => {
        const Icon = item.icon;
        const isActive = pathname === item.href || pathname.startsWith(`${item.href}/`);
        return (
          <Link
            key={item.key}
            href={item.href}
            onClick={onNavigate}
            aria-current={isActive ? "page" : undefined}
            className={cn(
              "flex items-center justify-between gap-2 rounded-md px-3 py-2 text-sm font-medium transition-colors",
              isActive
                ? "bg-sidebar-accent text-sidebar-accent-foreground"
                : "text-muted-foreground hover:bg-sidebar-accent/60 hover:text-sidebar-foreground",
            )}
          >
            <span className="flex items-center gap-2.5">
              <Icon className="size-4 shrink-0" />
              <span>{t(`nav.${item.key}`)}</span>
            </span>
            {item.badgeKey ? (
              <Badge variant="muted" className="text-[10px] font-normal">
                {item.badgeKey === "plannedM1"
                  ? "M1"
                  : item.badgeKey === "plannedM2"
                    ? "M2"
                    : "P5"}
              </Badge>
            ) : null}
          </Link>
        );
      })}
    </nav>
  );
}

export function AppSidebar() {
  const t = useTranslations("badges");
  return (
    <aside className="hidden w-64 shrink-0 flex-col border-r border-sidebar-border bg-sidebar lg:flex">
      <div className="flex h-14 items-center border-b border-sidebar-border px-2">
        <SidebarBrand />
      </div>
      <SidebarNav />
      <Separator />
      <div className="p-3">
        <div className="rounded-lg border border-border bg-surface px-3 py-2.5 text-xs text-muted-foreground">
          <div className="font-medium text-foreground">{t("foundation")}</div>
          <div className="mt-0.5">{t("unavailable")}</div>
        </div>
      </div>
    </aside>
  );
}

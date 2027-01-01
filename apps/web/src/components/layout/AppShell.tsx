"use client";

import * as React from "react";
import { useTranslations } from "next-intl";

import { Sheet, SheetContent, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { TooltipProvider } from "@/components/ui/tooltip";

import { AppSidebar, SidebarBrand, SidebarNav } from "./AppSidebar";
import { AppTopbar } from "./AppTopbar";

export function AppShell({ children }: { children: React.ReactNode }) {
  const t = useTranslations();
  const [mobileOpen, setMobileOpen] = React.useState(false);

  return (
    <TooltipProvider>
      <div className="flex min-h-screen w-full bg-background text-foreground">
        <AppSidebar />

        <Sheet open={mobileOpen} onOpenChange={setMobileOpen}>
          <SheetContent
            side="left"
            closeLabel={t("nav.closeMenu")}
            className="p-0"
            data-testid="mobile-nav-sheet"
          >
            <SheetHeader className="border-b border-sidebar-border px-2 py-2">
              <SheetTitle className="sr-only">{t("nav.sidebarLabel")}</SheetTitle>
              <SidebarBrand />
            </SheetHeader>
            <SidebarNav onNavigate={() => setMobileOpen(false)} />
          </SheetContent>
        </Sheet>

        <div className="flex min-w-0 flex-1 flex-col">
          <AppTopbar onOpenMobileMenu={() => setMobileOpen(true)} />
          <main className="mx-auto w-full max-w-6xl flex-1 px-4 py-6 sm:px-6 lg:px-8">
            {children}
          </main>
        </div>
      </div>
    </TooltipProvider>
  );
}

import { getTranslations, setRequestLocale } from "next-intl/server";

import { PageHeader } from "@/components/layout/PageHeader";
import { Badge } from "@/components/ui/badge";
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";

import { SettingsControls } from "./SettingsControls";

export default async function SettingsPage({
  params,
}: {
  params: Promise<{ locale: string }>;
}) {
  const { locale } = await params;
  setRequestLocale(locale);
  const t = await getTranslations();

  return (
    <div className="space-y-6">
      <PageHeader
        title={t("settings.title")}
        description={t("settings.subtitle")}
        badge={<Badge variant="outline">{t("badges.foundation")}</Badge>}
      />
      <SettingsControls />
      <Card className="border-dashed bg-surface">
        <CardHeader>
          <div className="flex items-center justify-between gap-2">
            <CardTitle className="text-base">{t("settings.deferredTitle")}</CardTitle>
            <Badge variant="muted">{t("badges.unavailable")}</Badge>
          </div>
          <CardDescription>{t("settings.deferredDescription")}</CardDescription>
        </CardHeader>
      </Card>
    </div>
  );
}

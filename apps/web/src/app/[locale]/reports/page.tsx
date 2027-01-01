import { getTranslations, setRequestLocale } from "next-intl/server";

import { PageHeader } from "@/components/layout/PageHeader";
import { ComingSoonState } from "@/components/layout/StateViews";
import { Badge } from "@/components/ui/badge";

export default async function ReportsPage({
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
        title={t("reports.title")}
        description={t("reports.subtitle")}
        badge={<Badge variant="muted">{t("badges.plannedPhase5")}</Badge>}
      />
      <ComingSoonState
        badge={t("badges.unavailable")}
        title={t("reports.emptyTitle")}
        description={t("reports.emptyDescription")}
      />
    </div>
  );
}

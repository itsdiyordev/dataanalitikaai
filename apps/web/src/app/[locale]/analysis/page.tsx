import { SparklesIcon } from "lucide-react";
import { getTranslations, setRequestLocale } from "next-intl/server";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState } from "@/components/layout/StateViews";
import { Badge } from "@/components/ui/badge";

export default async function AnalysisPage({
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
        title={t("analysis.title")}
        description={t("analysis.subtitle")}
        badge={<Badge variant="muted">{t("badges.plannedM2")}</Badge>}
      />
      <EmptyState
        icon={<SparklesIcon className="size-5" aria-hidden="true" />}
        badge={t("badges.unavailable")}
        title={t("analysis.emptyTitle")}
        description={t("analysis.emptyDescription")}
      />
    </div>
  );
}

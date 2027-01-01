import { DatabaseIcon } from "lucide-react";
import { getTranslations, setRequestLocale } from "next-intl/server";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState } from "@/components/layout/StateViews";
import { Badge } from "@/components/ui/badge";

export default async function DatasetsPage({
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
        title={t("datasets.title")}
        description={t("datasets.subtitle")}
        badge={<Badge variant="muted">{t("badges.plannedM1")}</Badge>}
      />
      <EmptyState
        icon={<DatabaseIcon className="size-5" aria-hidden="true" />}
        badge={t("badges.unavailable")}
        title={t("datasets.emptyTitle")}
        description={t("datasets.emptyDescription")}
      />
    </div>
  );
}

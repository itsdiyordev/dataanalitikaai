import { ArrowRightIcon, DatabaseIcon, FileTextIcon, SparklesIcon } from "lucide-react";
import { getTranslations, setRequestLocale } from "next-intl/server";

import { PageHeader } from "@/components/layout/PageHeader";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Link } from "@/lib/i18n/navigation";

export default async function DashboardPage({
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
        title={t("dashboard.title")}
        description={t("dashboard.subtitle")}
        badge={<Badge variant="outline">{t("badges.foundation")}</Badge>}
      />

      <Card className="bg-surface">
        <CardHeader>
          <CardTitle className="text-lg">{t("dashboard.gettingStartedTitle")}</CardTitle>
          <CardDescription>{t("dashboard.gettingStartedDescription")}</CardDescription>
        </CardHeader>
        <CardFooter className="flex flex-wrap gap-3">
          <Button asChild>
            <Link href="/datasets">
              {t("dashboard.inspectDatasets")}
              <ArrowRightIcon className="size-4" />
            </Link>
          </Button>
          <Button variant="outline" asChild>
            <Link href="/analysis">{t("dashboard.inspectAnalysis")}</Link>
          </Button>
        </CardFooter>
      </Card>

      <div className="grid gap-4 md:grid-cols-3">
        <Card className="bg-surface">
          <CardHeader>
            <div className="flex items-center justify-between gap-2">
              <div className="flex size-9 items-center justify-center rounded-lg border border-border bg-muted text-foreground">
                <DatabaseIcon className="size-4" aria-hidden="true" />
              </div>
              <Badge variant="muted">{t("badges.plannedM1")}</Badge>
            </div>
            <CardTitle className="pt-2 text-base">{t("dashboard.cards.datasetsTitle")}</CardTitle>
            <CardDescription>{t("dashboard.cards.datasetsDescription")}</CardDescription>
          </CardHeader>
          <CardContent>
            <p className="text-xs font-medium text-muted-foreground">
              {t("dashboard.cards.datasetsStatus")}
            </p>
          </CardContent>
        </Card>

        <Card className="bg-surface">
          <CardHeader>
            <div className="flex items-center justify-between gap-2">
              <div className="flex size-9 items-center justify-center rounded-lg border border-border bg-muted text-foreground">
                <SparklesIcon className="size-4" aria-hidden="true" />
              </div>
              <Badge variant="muted">{t("badges.plannedM2")}</Badge>
            </div>
            <CardTitle className="pt-2 text-base">{t("dashboard.cards.analysisTitle")}</CardTitle>
            <CardDescription>{t("dashboard.cards.analysisDescription")}</CardDescription>
          </CardHeader>
          <CardContent>
            <p className="text-xs font-medium text-muted-foreground">
              {t("dashboard.cards.analysisStatus")}
            </p>
          </CardContent>
        </Card>

        <Card className="bg-surface">
          <CardHeader>
            <div className="flex items-center justify-between gap-2">
              <div className="flex size-9 items-center justify-center rounded-lg border border-border bg-muted text-foreground">
                <FileTextIcon className="size-4" aria-hidden="true" />
              </div>
              <Badge variant="muted">{t("badges.plannedPhase5")}</Badge>
            </div>
            <CardTitle className="pt-2 text-base">{t("dashboard.cards.reportsTitle")}</CardTitle>
            <CardDescription>{t("dashboard.cards.reportsDescription")}</CardDescription>
          </CardHeader>
          <CardContent>
            <p className="text-xs font-medium text-muted-foreground">
              {t("dashboard.cards.reportsStatus")}
            </p>
          </CardContent>
        </Card>
      </div>
    </div>
  );
}

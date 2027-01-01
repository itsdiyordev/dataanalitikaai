import { useTranslations } from "next-intl";

import { ErrorState } from "@/components/layout/StateViews";
import { Button } from "@/components/ui/button";
import { Link } from "@/lib/i18n/navigation";

export default function LocaleNotFound() {
  const t = useTranslations("states");

  return (
    <ErrorState
      title={t("notFoundTitle")}
      description={t("notFoundDescription")}
      action={
        <Button asChild>
          <Link href="/dashboard">{t("backToDashboard")}</Link>
        </Button>
      }
    />
  );
}

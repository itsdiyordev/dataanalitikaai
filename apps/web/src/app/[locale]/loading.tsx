import { useTranslations } from "next-intl";

import { PageLoadingSkeleton } from "@/components/layout/StateViews";

export default function LocaleLoading() {
  const t = useTranslations("states");
  return <PageLoadingSkeleton label={t("loading")} />;
}

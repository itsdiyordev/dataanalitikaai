"use client";

import * as React from "react";
import { useTranslations } from "next-intl";

import { ErrorState } from "@/components/layout/StateViews";
import { Button } from "@/components/ui/button";

export default function LocaleError({
  reset,
}: {
  error: Error & { digest?: string };
  reset: () => void;
}) {
  const t = useTranslations("states");

  return (
    <ErrorState
      title={t("errorTitle")}
      description={t("errorDescription")}
      action={
        <Button variant="outline" onClick={reset}>
          {t("retry")}
        </Button>
      }
    />
  );
}

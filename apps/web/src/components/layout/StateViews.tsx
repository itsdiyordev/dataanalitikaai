import * as React from "react";
import {
  AlertTriangleIcon,
  ClockIcon,
  LockIcon,
  ServerOffIcon,
  WifiOffIcon,
} from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Card, CardContent } from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";

interface StateCardProps {
  icon: React.ReactNode;
  title: string;
  description: string;
  badge?: string;
  action?: React.ReactNode;
}

export function StateCard({ icon, title, description, badge, action }: StateCardProps) {
  return (
    <Card className="border-dashed bg-surface">
      <CardContent className="flex flex-col items-center justify-center px-6 py-12 text-center">
        <div className="mb-4 flex size-12 items-center justify-center rounded-full border border-border bg-muted text-muted-foreground">
          {icon}
        </div>
        {badge ? (
          <Badge variant="muted" className="mb-3">
            {badge}
          </Badge>
        ) : null}
        <h2 className="text-base font-semibold tracking-tight text-foreground">{title}</h2>
        <p className="mt-1.5 max-w-md text-sm text-muted-foreground">{description}</p>
        {action ? <div className="mt-5">{action}</div> : null}
      </CardContent>
    </Card>
  );
}

export function EmptyState(props: Omit<StateCardProps, "icon"> & { icon: React.ReactNode }) {
  return <StateCard {...props} />;
}

export function ComingSoonState(props: Omit<StateCardProps, "icon">) {
  return <StateCard icon={<ClockIcon className="size-5" aria-hidden="true" />} {...props} />;
}

export function ErrorState(props: Omit<StateCardProps, "icon">) {
  return (
    <StateCard
      icon={<AlertTriangleIcon className="size-5 text-destructive" aria-hidden="true" />}
      {...props}
    />
  );
}

export function ApiUnavailableState(props: Omit<StateCardProps, "icon">) {
  return (
    <StateCard icon={<ServerOffIcon className="size-5 text-warning" aria-hidden="true" />} {...props} />
  );
}

export function NetworkErrorState(props: Omit<StateCardProps, "icon">) {
  return (
    <StateCard icon={<WifiOffIcon className="size-5 text-destructive" aria-hidden="true" />} {...props} />
  );
}

export function UnauthorizedState(props: Omit<StateCardProps, "icon">) {
  return <StateCard icon={<LockIcon className="size-5" aria-hidden="true" />} {...props} />;
}

export function PageLoadingSkeleton({ label }: { label: string }) {
  return (
    <div role="status" aria-live="polite" aria-label={label} className="space-y-6">
      <div className="space-y-2 border-b border-border pb-5">
        <Skeleton className="h-8 w-56" />
        <Skeleton className="h-4 w-96 max-w-full" />
      </div>
      <div className="grid gap-4 md:grid-cols-3">
        <Skeleton className="h-36 rounded-xl" />
        <Skeleton className="h-36 rounded-xl" />
        <Skeleton className="h-36 rounded-xl" />
      </div>
      <Skeleton className="h-48 rounded-xl" />
    </div>
  );
}

"use client";

import { useParams } from "next/navigation";
import { ExecutionDetailView } from "@/components/execution-detail";

export default function ExecutionPage() {
  const params = useParams<{ id: string }>();
  return <ExecutionDetailView id={params.id} />;
}

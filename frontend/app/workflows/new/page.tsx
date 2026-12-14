import { WorkflowEditor } from "@/components/workflow-editor";

export default function NewWorkflowPage() {
  return (
    <div className="mx-auto w-full max-w-6xl px-4 py-6 md:px-8 md:py-8">
      <p className="text-xs tracking-[0.14em] text-muted-foreground uppercase">New workflow</p>
      <h1 className="mt-1 font-heading text-4xl tracking-tight">Write the DAG</h1>
      <p className="mt-2 max-w-xl text-sm text-muted-foreground">
        Tasks can be log, delay, shell, or http. <span className="font-code">dependsOn</span> is the edge list. The editor checks the YAML before it saves.
      </p>
      <div className="mt-6">
        <WorkflowEditor />
      </div>
    </div>
  );
}

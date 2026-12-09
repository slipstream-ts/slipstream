import { TopNav } from "@/components/top-nav";
import { HeroSyncStage } from "@/components/hero-sync-stage";
import { ArchitectureThesis } from "@/components/architecture-thesis";
import { ProtocolColorBlocks } from "@/components/protocol-color-blocks";
import { DeployMatrix } from "@/components/deploy-matrix";

export default function HomePage() {
  return (
    <div className="min-h-screen w-full">
      <TopNav />
      <main>
        <HeroSyncStage />
        <ArchitectureThesis />
        <ProtocolColorBlocks />
        <DeployMatrix />
      </main>
    </div>
  );
}

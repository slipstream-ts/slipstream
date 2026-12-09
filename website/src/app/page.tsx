import { TopNav } from "@/components/top-nav";
import { HeroSyncStage } from "@/components/hero-sync-stage";
import { QuickSetup } from "@/components/quick-setup";
import { Capabilities } from "@/components/capabilities";
import { DeployMatrix } from "@/components/deploy-matrix";

export default function HomePage() {
  return (
    <div className="min-h-screen w-full">
      <TopNav />
      <main>
        <HeroSyncStage />
        <QuickSetup />
        <Capabilities />
        <DeployMatrix />
      </main>
    </div>
  );
}

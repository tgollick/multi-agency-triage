import type { Actor, ActorRole } from "./types/api";

export type ActiveTab = "triage" | "review";

const ACTOR_PRESETS: Record<ActorRole, { label: string; actor: Actor }> = {
  NHS_CLINICIAN: {
    label: "NHS Clinician",
    actor: { actorId: "nhs94vx2", role: "NHS_CLINICIAN" },
  },
  POLICE_DISPATCHER: {
    label: "Police Dispatch",
    actor: { actorId: "pcad15934mc", role: "POLICE_DISPATCHER" },
  },
  LA_SOCIAL_WORKER: {
    label: "LA Social Worker",
    actor: { actorId: "lasw7721kl", role: "LA_SOCIAL_WORKER" },
  },
  MASH_COORDINATOR: {
    label: "MASH Coordinator",
    actor: { actorId: "mash8348cx", role: "MASH_COORDINATOR" },
  },
};

type Props = {
  actor: Actor;
  setActor: React.Dispatch<React.SetStateAction<Actor>>;
  activeTab: ActiveTab;
  onTabChange: (tab: ActiveTab) => void;
};

const Header = ({ actor, setActor, activeTab, onTabChange }: Props) => {
  const isCoordinator = actor.role === "MASH_COORDINATOR";

  return (
    <header className="w-full bg-blue-500 text-white shadow-sm">
      <div className="mx-auto max-w-[1600px] px-6 py-4 flex flex-wrap items-center justify-between gap-4">
        <div className="flex flex-wrap items-center gap-8">
          <div>
            <h1 className="text-lg font-semibold leading-tight">Multi Agency Triage System</h1>
            <p className="text-xs text-blue-100 font-mono">
              Active session: {actor.actorId} ({actor.role})
            </p>
          </div>

          <nav
            role="tablist"
            aria-label="Workbench views"
            className="flex items-center gap-1 rounded-md bg-blue-600/70 p-1"
          >
            <button
              type="button"
              role="tab"
              aria-selected={activeTab === "triage"}
              onClick={() => onTabChange("triage")}
              className={`px-3 py-1.5 rounded text-sm font-medium transition-colors cursor-pointer ${
                activeTab === "triage"
                  ? "bg-white text-blue-700 shadow-xs"
                  : "text-blue-100 hover:bg-blue-600 hover:text-white"
              }`}
            >
              Triage Queue
            </button>

            <button
              type="button"
              role="tab"
              aria-selected={activeTab === "review"}
              onClick={() => onTabChange("review")}
              className={`inline-flex items-center gap-1.5 px-3 py-1.5 rounded text-sm font-medium transition-colors cursor-pointer ${
                activeTab === "review"
                  ? "bg-white text-blue-700 shadow-xs"
                  : "text-blue-100 hover:bg-blue-600 hover:text-white"
              }`}
            >
              <span>Stewardship Review</span>
              {!isCoordinator && (
                <span
                  className={`rounded px-1.5 py-0.5 text-[10px] font-semibold uppercase ${
                    activeTab === "review"
                      ? "bg-amber-100 text-amber-900"
                      : "bg-blue-700/80 text-blue-100"
                  }`}
                >
                  Coordinator
                </span>
              )}
            </button>
          </nav>
        </div>

        <div className="flex flex-row gap-3 items-center">
          <label htmlFor="currentActor" className="text-sm">
            Actor Selected:
          </label>
          <select
            id="currentActor"
            value={actor.role}
            className="bg-gray-50 text-black px-2.5 py-1.5 rounded text-sm"
            onChange={(e) => setActor(ACTOR_PRESETS[e.target.value as ActorRole].actor)}
          >
            {Object.entries(ACTOR_PRESETS).map(([role, { label }]) => (
              <option key={role} value={role}>
                {label}
              </option>
            ))}
          </select>
        </div>
      </div>
    </header>
  );
};

export default Header;

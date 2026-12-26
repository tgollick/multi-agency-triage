import type { Actor, ActorRole } from "./types/api";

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
};

const Header = ({ actor, setActor }: Props) => {
  return (
    <header className="w-full px-10 py-5 justify-between items-center flex flex-row text-white bg-blue-500">
      <div>
        <h1 className="text-lg font-semibold">Multi Agency Triage System</h1>
        <p className="text-xs text-blue-100 font-mono">
          Active session: {actor.actorId} ({actor.role})
        </p>
      </div>
      <div className="flex flex-row gap-3 items-center">
        <label htmlFor="currentActor" className="text-sm">
          Actor Selected:
        </label>
        <select
          id="currentActor"
          value={actor.role}
          className="bg-gray-50 text-black px-2 py-1 rounded text-sm"
          onChange={(e) => setActor(ACTOR_PRESETS[e.target.value as ActorRole].actor)}
        >
          {Object.entries(ACTOR_PRESETS).map(([role, { label }]) => (
            <option key={role} value={role}>
              {label}
            </option>
          ))}
        </select>
      </div>
    </header>
  );
};

export default Header;

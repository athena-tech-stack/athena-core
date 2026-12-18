import RetryButton from '@athena/frontend/RetryButton'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useMemo } from "react";

import { useRunProfiles } from "@/api/hooks/compute";
import {
  DEFAULT_RUN_PROFILE_SELECTION,
  type RunProfileSelection,
  type RunProfileSelectionValue,
} from "@/api/runRequests";
import DialogSelect from "@/components/ui/DialogSelect";
import type { RunProfileSummary } from "@/types";

const EMPTY_RUN_PROFILES: RunProfileSummary[] = [];

interface RunProfilePickerProps {
  labId: string;
  value: RunProfileSelectionValue;
  onChange: (selection: RunProfileSelectionValue) => void;
}

function selectedProfileId(value: RunProfileSelectionValue): string {
  if (value === undefined) return "__default__";
  if (value === null) return "__none__";
  return value.source === "saved" ? value.profile_id : "__none__";
}

export function RunProfilePicker({
  labId,
  value,
  onChange,
}: RunProfilePickerProps) {
  const profilesQuery = useRunProfiles(labId);
  const { data, isLoading } = profilesQuery;
  const hasSnapshot = data !== undefined;
  const profiles = data?.profiles ?? EMPTY_RUN_PROFILES;
  const options = useMemo(
    () => [
      { value: "__default__", label: "Default" },
      { value: "__none__", label: "None" },
      ...profiles.map((profile) => ({
        value: profile.id,
        label: profile.name,
      })),
    ],
    [profiles],
  );
  const current = selectedProfileId(value);
  if (isLoading && !hasSnapshot) {
    return (
      <DialogSelect
        id="run-preparation-profile"
        value={null}
        options={[]}
        onChange={() => {}}
        disabled
        placeholder={<LoadingSpinner label="Loading run profiles" />}
      />
    );
  }
  if (profilesQuery.isError && !hasSnapshot) {
    return (
      <div className="flex items-center gap-3 text-sm" role="alert">
        <span className="text-fg-muted">Run profiles are unavailable.</span>
        <RetryButton
          type="button"
          className="text-sm"
          onClick={() => profilesQuery.refetch()}
        >
          Retry
        </RetryButton>
      </div>
    );
  }
  return (
    <DialogSelect
      id="run-preparation-profile"
      value={current}
      options={options}
      onChange={(next) => {
        if (next === "__default__") {
          onChange(DEFAULT_RUN_PROFILE_SELECTION);
          return;
        }
        onChange(
          next === "__none__"
            ? null
            : { source: "saved", profile_id: next } satisfies RunProfileSelection,
        );
      }}
      renderValue={(option) => (
        <span
          className={
            option?.value === "__none__" || option?.value === "__default__"
              ? "text-fg-muted"
              : undefined
          }
        >
          {option?.label ?? "Default"}
        </span>
      )}
    />
  );
}

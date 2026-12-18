import { fireEvent, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { RunProfilePicker } from "../RunProfilePicker";

const mockUseRunProfiles = vi.fn();

vi.mock("@/api/hooks/compute", () => ({
  useRunProfiles: () => mockUseRunProfiles(),
}));

vi.mock("@/components/ui/DialogSelect", () => ({
  default: ({
    value,
    options,
    onChange,
    disabled,
    placeholder,
  }: {
    value: string | null;
    options: Array<{ value: string; label: string }>;
    onChange: (value: string) => void;
    disabled?: boolean;
    placeholder?: ReactNode;
  }) => (
    <>
      {typeof placeholder === "string" ? null : placeholder}
      <select
        aria-label="Run profile"
        value={value ?? ""}
        onChange={(event) => onChange(event.target.value)}
        disabled={disabled}
      >
        {value === null && placeholder ? (
          <option value="">{typeof placeholder === "string" ? placeholder : ''}</option>
        ) : null}
        {options.map((option) => (
          <option key={option.value} value={option.value}>
            {option.label}
          </option>
        ))}
      </select>
    </>
  ),
}));

describe("RunProfilePicker", () => {
  beforeEach(() => {
    mockUseRunProfiles.mockReturnValue({
      data: {
        profiles: [{
          id: "profile-1",
          name: "GPU profile",
          created_at: "2026-01-01T00:00:00Z",
        }],
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    });
  });

  it("offers Default, None, and saved selections with wire-distinct values", () => {
    const onChange = vi.fn();
    render(
      <RunProfilePicker labId="lab-1" value={undefined} onChange={onChange} />,
    );

    const picker = screen.getByRole("combobox", { name: "Run profile" });
    expect(picker).toHaveValue("__default__");
    expect(screen.getByRole("option", { name: "Default" })).toBeInTheDocument();
    expect(screen.getByRole("option", { name: "None" })).toBeInTheDocument();
    expect(
      screen.getByRole("option", { name: "GPU profile" }),
    ).toBeInTheDocument();

    fireEvent.change(picker, { target: { value: "__none__" } });
    fireEvent.change(picker, { target: { value: "profile-1" } });
    fireEvent.change(picker, { target: { value: "__default__" } });

    expect(onChange).toHaveBeenNthCalledWith(1, null);
    expect(onChange).toHaveBeenNthCalledWith(2, {
      source: "saved",
      profile_id: "profile-1",
    });
    expect(onChange).toHaveBeenNthCalledWith(3, undefined);
  });

  it("keeps the picker shape while profiles load", () => {
    mockUseRunProfiles.mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: vi.fn(),
    });

    render(<RunProfilePicker labId="lab-1" value={undefined} onChange={vi.fn()} />);

    const picker = screen.getByRole("combobox", { name: "Run profile" });
    expect(picker).toBeDisabled();
    expect(screen.getByRole("status", { name: "Loading run profiles" })).toBeInTheDocument();
    expect(picker).not.toHaveTextContent("Loading run profiles…");
  });

  it("retries a failed first read instead of hiding saved profiles", () => {
    const refetch = vi.fn();
    mockUseRunProfiles.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    });

    render(<RunProfilePicker labId="lab-1" value={undefined} onChange={vi.fn()} />);

    expect(screen.getByRole("alert")).toHaveTextContent("Run profiles are unavailable.");
    expect(screen.queryByRole("combobox", { name: "Run profile" })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(refetch).toHaveBeenCalledOnce();
  });

  it("keeps cached saved profiles visible when refresh fails", () => {
    mockUseRunProfiles.mockReturnValue({
      data: {
        profiles: [{ id: "profile-1", name: "GPU profile", created_at: "2026-01-01T00:00:00Z" }],
      },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    });

    render(<RunProfilePicker labId="lab-1" value={undefined} onChange={vi.fn()} />);

    expect(screen.getByRole("option", { name: "GPU profile" })).toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});

"use client";

import { useState } from "react";
import { useRouter } from "next/navigation";

interface PickupResponse {
  status: string;
  package_id: string;
  trace_id: string;
}

export default function DashboardPage() {
  const router = useRouter();
  const [senderAddress, setSenderAddress] = useState("");
  const [weight, setWeight] = useState("1.5");
  const [priority, setPriority] = useState("standard");
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<PickupResponse | null>(null);
  const [error, setError] = useState("");

  async function handleLogout() {
    await fetch("/api/auth/logout", { method: "POST" });
    router.push("/login");
    router.refresh();
  }

  async function handleSubmit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault();
    setError("");
    setResult(null);
    setLoading(true);

    const payload = {
      package_id: crypto.randomUUID(),
      sender_address: senderAddress,
      weight_kg: parseFloat(weight),
      priority,
      courier_id: crypto.randomUUID(),
    };

    try {
      const res = await fetch("/api/pickup", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });

      const data = await res.json();

      if (!res.ok) {
        setError(data.error || `Request failed (${res.status})`);
      } else {
        setResult(data);
        setSenderAddress("");
        setWeight("1.5");
        setPriority("standard");
      }
    } catch (err) {
      setError("Network error — is the backend running?");
    } finally {
      setLoading(false);
    }
  }

  return (
    <div className="min-h-screen bg-gray-900 p-6">
      <div className="max-w-2xl mx-auto">
        <header className="flex items-center justify-between mb-8">
          <h1 className="text-2xl font-bold text-white">Courier System</h1>
          <button
            onClick={handleLogout}
            className="px-4 py-2 text-sm text-gray-300 hover:text-white border border-gray-600 hover:border-gray-400 rounded transition-colors"
          >
            Logout
          </button>
        </header>

        <div className="bg-gray-800 rounded-lg shadow-lg p-6">
          <h2 className="text-lg font-semibold text-white mb-4">
            Send Package
          </h2>

          <form onSubmit={handleSubmit} className="space-y-4">
            <div>
              <label htmlFor="sender_address" className="block text-sm text-gray-300 mb-1">
                Sender Address
              </label>
              <input
                id="sender_address"
                type="text"
                required
                value={senderAddress}
                onChange={(e) => setSenderAddress(e.target.value)}
                className="w-full px-3 py-2 bg-gray-700 border border-gray-600 rounded text-white placeholder-gray-400 focus:outline-none focus:ring-2 focus:ring-blue-500"
                placeholder="Jl. Sudirman No. 1, Jakarta"
              />
            </div>

            <div className="grid grid-cols-2 gap-4">
              <div>
                <label htmlFor="weight" className="block text-sm text-gray-300 mb-1">
                  Weight (kg)
                </label>
                <input
                  id="weight"
                  type="number"
                  required
                  min="0.1"
                  max="50"
                  step="0.1"
                  value={weight}
                  onChange={(e) => setWeight(e.target.value)}
                  className="w-full px-3 py-2 bg-gray-700 border border-gray-600 rounded text-white placeholder-gray-400 focus:outline-none focus:ring-2 focus:ring-blue-500"
                />
              </div>

              <div>
                <label htmlFor="priority" className="block text-sm text-gray-300 mb-1">
                  Priority
                </label>
                <select
                  id="priority"
                  value={priority}
                  onChange={(e) => setPriority(e.target.value)}
                  className="w-full px-3 py-2 bg-gray-700 border border-gray-600 rounded text-white focus:outline-none focus:ring-2 focus:ring-blue-500"
                >
                  <option value="standard">Standard</option>
                  <option value="express">Express</option>
                  <option value="same-day">Same Day</option>
                </select>
              </div>
            </div>

            <button
              type="submit"
              disabled={loading}
              className="w-full py-2 px-4 bg-blue-600 hover:bg-blue-700 disabled:bg-blue-800 disabled:cursor-not-allowed text-white font-medium rounded transition-colors"
            >
              {loading ? "Sending..." : "Send Package"}
            </button>
          </form>

          {error && (
            <div className="mt-4 p-3 bg-red-900/50 border border-red-700 rounded" role="alert">
              <p className="text-red-300 text-sm">{error}</p>
            </div>
          )}

          {result && (
            <div className="mt-4 p-4 bg-green-900/50 border border-green-700 rounded">
              <p className="text-green-300 font-medium mb-2">Package sent successfully</p>
              <dl className="space-y-1 text-sm">
                <div className="flex gap-2">
                  <dt className="text-gray-400">Status:</dt>
                  <dd className="text-white">{result.status}</dd>
                </div>
                <div className="flex gap-2">
                  <dt className="text-gray-400">Package ID:</dt>
                  <dd className="text-white font-mono text-xs">{result.package_id}</dd>
                </div>
                <div className="flex gap-2">
                  <dt className="text-gray-400">Trace ID:</dt>
                  <dd className="text-white font-mono text-xs">{result.trace_id}</dd>
                </div>
              </dl>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

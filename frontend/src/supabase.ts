import { createClient } from '@supabase/supabase-js';

const url = import.meta.env.VITE_SUPABASE_URL as string | undefined;
const publishableKey = import.meta.env.VITE_SUPABASE_PUBLISHABLE_KEY as string | undefined;
export const cloudAuthEnabled = import.meta.env.VITE_APP_ENV === 'cloud';
export const simulationControlsEnabled = !cloudAuthEnabled || import.meta.env.VITE_SIM_CONTROL_ENABLED === 'true';
export const supabase = url && publishableKey
  ? createClient(url, publishableKey, { auth: { autoRefreshToken: true, persistSession: true, detectSessionInUrl: true } })
  : null;
if (cloudAuthEnabled && !supabase) {
  console.error('Cloud Auth enabled but VITE_SUPABASE_URL / VITE_SUPABASE_PUBLISHABLE_KEY are missing.');
}

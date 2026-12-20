import { useState, type FormEvent } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { getCurrentUser, login as loginApi } from '@/api/auth';
import { apiErrorMessage } from '@/api/client';
import { IS_DEMO } from '@/lib/demo';
import { toast } from '@/lib/toast';
import { connectWebSocket } from '@/lib/websocket';
import { useAuthStore } from '@/store/authStore';

/** Only a path inside this app is followed after signing in, never another site. */
function safeRedirect(target: string | null): string {
  return target && target.startsWith('/') && !target.startsWith('//') ? target : '/';
}

/**
 * Sign-in page: POST /api/users/login -> store the JWT -> back to where the user was going.
 */
export default function LoginPage() {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const setToken = useAuthStore((s) => s.setToken);
  const setUser = useAuthStore((s) => s.setUser);
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!username.trim() || !password) {
      setError('Enter your username and your password.');
      return;
    }
    setBusy(true);
    setError(null);
    try {
      const res = await loginApi({ username: username.trim(), password });
      setToken(res.token);

      // Fetch the full profile to enrich the auth store.
      try {
        setUser(await getCurrentUser());
      } catch {
        // Best-effort: the claims in the JWT are enough for the pages to work.
      }

      connectWebSocket().catch((err) => console.warn('WS connect failed:', err));

      const me = useAuthStore.getState().user;
      toast.success(`Signed in as ${me?.username}. Your paddle is number ${me?.id}.`);
      navigate(safeRedirect(searchParams.get('redirect')), { replace: true });
    } catch (err: unknown) {
      setError(apiErrorMessage(err, 'Signing in did not work. Check that the services are running.'));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="page">
      <form className="form" onSubmit={handleSubmit} noValidate>
        <h1 className="h1">Sign in</h1>

        {IS_DEMO && (
          <p className="notice">
            In this demo any username and password will sign you in. Use the name admin to see
            the admin pages.
          </p>
        )}

        {searchParams.get('ended') && !error && (
          <p className="notice">Your session has ended. Sign in again to carry on.</p>
        )}

        {error && (
          <p className="notice notice--alert" role="alert">
            {error}
          </p>
        )}

        <label className="field">
          <span className="field__label">Username</span>
          <input
            className="input"
            name="username"
            autoComplete="username"
            autoCapitalize="none"
            value={username}
            onChange={(e) => setUsername(e.target.value)}
          />
        </label>

        <label className="field">
          <span className="field__label">Password</span>
          <input
            className="input"
            type="password"
            name="password"
            autoComplete="current-password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
          />
        </label>

        <button type="submit" className="btn btn--big" disabled={busy}>
          {busy ? 'Signing in' : 'Sign in'}
        </button>

        <p className="form__foot">
          No account yet?{' '}
          <Link className="textlink" to="/register">
            Register for a paddle
          </Link>
        </p>
      </form>
    </div>
  );
}

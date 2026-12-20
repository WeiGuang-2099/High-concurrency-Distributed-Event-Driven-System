import { useState, type FormEvent } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { getCurrentUser, login as loginApi, register as registerApi } from '@/api/auth';
import { apiErrorMessage } from '@/api/client';
import { toast } from '@/lib/toast';
import { connectWebSocket } from '@/lib/websocket';
import { useAuthStore } from '@/store/authStore';

type FieldName = 'username' | 'email' | 'password' | 'confirm';

type Values = Record<FieldName, string>;

/** The same rules the user service enforces, checked here first so the answer is immediate. */
function validate(values: Values): Partial<Record<FieldName, string>> {
  const errors: Partial<Record<FieldName, string>> = {};
  const username = values.username.trim();
  if (username.length < 3 || username.length > 50) {
    errors.username = 'Use between 3 and 50 characters.';
  }
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(values.email.trim())) {
    errors.email = 'Enter an email address, such as name@example.com.';
  }
  if (values.password.length < 8) {
    errors.password = 'Use at least 8 characters.';
  }
  if (values.confirm !== values.password) {
    errors.confirm = 'This does not match the password above.';
  }
  return errors;
}

/**
 * Registration page: POST /api/users/register -> sign in with the new account -> home.
 */
export default function RegisterPage() {
  const navigate = useNavigate();
  const setToken = useAuthStore((s) => s.setToken);
  const setUser = useAuthStore((s) => s.setUser);
  const [values, setValues] = useState<Values>({ username: '', email: '', password: '', confirm: '' });
  const [fieldErrors, setFieldErrors] = useState<Partial<Record<FieldName, string>>>({});
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const set = (name: FieldName) => (e: React.ChangeEvent<HTMLInputElement>) =>
    setValues((v) => ({ ...v, [name]: e.target.value }));

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const found = validate(values);
    setFieldErrors(found);
    if (Object.keys(found).length > 0) return;

    setBusy(true);
    setError(null);
    try {
      const username = values.username.trim();
      await registerApi({ username, email: values.email.trim(), password: values.password });

      // Sign in with the new account straight away.
      const loginRes = await loginApi({ username, password: values.password });
      setToken(loginRes.token);

      try {
        setUser(await getCurrentUser());
      } catch {
        // Best-effort: the claims in the JWT are enough for the pages to work.
      }

      connectWebSocket().catch((err) => console.warn('WS connect failed:', err));

      const me = useAuthStore.getState().user;
      toast.success(`You are registered. Your paddle is number ${me?.id}.`);
      navigate('/', { replace: true });
    } catch (err: unknown) {
      setError(apiErrorMessage(err, 'Registering did not work. Check that the services are running.'));
    } finally {
      setBusy(false);
    }
  };

  const field = (
    name: FieldName,
    label: string,
    props: React.InputHTMLAttributes<HTMLInputElement>,
    hint?: string,
  ) => {
    const problem = fieldErrors[name];
    return (
      <label className="field">
        <span className="field__label">{label}</span>
        <input
          className="input"
          name={name}
          value={values[name]}
          onChange={set(name)}
          aria-invalid={problem ? true : undefined}
          aria-describedby={problem ? `${name}-error` : hint ? `${name}-hint` : undefined}
          {...props}
        />
        {problem ? (
          <span id={`${name}-error`} className="field__error">
            {problem}
          </span>
        ) : (
          hint && (
            <span id={`${name}-hint`} className="field__hint">
              {hint}
            </span>
          )
        )}
      </label>
    );
  };

  return (
    <div className="page">
      <form className="form" onSubmit={handleSubmit} noValidate>
        <h1 className="h1">Register</h1>
        <p className="lede">
          An account gives you a paddle number. That number, not your name, is what other
          bidders see next to your bids.
        </p>

        {error && (
          <p className="notice notice--alert" role="alert">
            {error}
          </p>
        )}

        {field('username', 'Username', { autoComplete: 'username', autoCapitalize: 'none' })}
        {field('email', 'Email', { type: 'email', autoComplete: 'email' })}
        {field('password', 'Password', { type: 'password', autoComplete: 'new-password' }, 'At least 8 characters.')}
        {field('confirm', 'Password again', { type: 'password', autoComplete: 'new-password' })}

        <button type="submit" className="btn btn--big" disabled={busy}>
          {busy ? 'Registering' : 'Register'}
        </button>

        <p className="form__foot">
          Already registered?{' '}
          <Link className="textlink" to="/login">
            Sign in
          </Link>
        </p>
      </form>
    </div>
  );
}

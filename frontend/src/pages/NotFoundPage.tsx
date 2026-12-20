import { Link } from 'react-router-dom';

/**
 * Shown for any address the app has no page for.
 */
export default function NotFoundPage() {
  return (
    <div className="page">
      <h1 className="h1">There is no page at this address</h1>
      <p className="lede">The link may be out of date, or the address was mistyped.</p>
      <div className="actions">
        <Link className="btn" to="/">
          See the open lots
        </Link>
      </div>
    </div>
  );
}

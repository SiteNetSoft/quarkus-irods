import { html, css } from 'lit';
import { QwcHotReloadElement } from 'qwc-hot-reload-element';
import { JsonRpc } from 'jsonrpc';

/** Dev UI page of the iRODS extension: zone, server version, negotiation result, pool counters. */
export class QwcIrodsCard extends QwcHotReloadElement {

    jsonRpc = new JsonRpc(this);

    static styles = css`
        table { border-collapse: collapse; margin: 12px; }
        td { padding: 4px 16px 4px 0; }
        td:first-child { color: var(--lumo-secondary-text-color); }
        .info { padding: 8px 12px; color: var(--lumo-secondary-text-color); }
        .error { padding: 8px 12px; color: var(--lumo-error-text-color); }
    `;

    static properties = {
        _info: { state: true },
        _error: { state: true }
    };

    connectedCallback() {
        super.connectedCallback();
        this.hotReload();
    }

    hotReload() {
        this._error = null;
        this.jsonRpc.info()
            .then(r => this._info = r.result)
            .catch(e => this._error = (e && e.message) || 'Failed to read the iRODS state');
    }

    render() {
        if (this._error) {
            return html`<div class="error">${this._error}</div>`;
        }
        if (!this._info) {
            return html`<div class="info">Loading...</div>`;
        }
        const i = this._info;
        const p = i.pool;
        return html`
            ${i.connected ? '' : html`<div class="error">Not connected: ${i.error}</div>`}
            <table>
                <tr><td>Zone</td><td>${i.zone ?? '-'}</td></tr>
                <tr><td>Server version</td><td>${i.relVersion ?? '-'}</td></tr>
                <tr><td>TLS (negotiation result)</td><td>${i.connected ? (i.secure ? 'yes' : 'no') : '-'}</td></tr>
                <tr><td>Pool active</td><td>${p.active}</td></tr>
                <tr><td>Pool idle</td><td>${p.idle}</td></tr>
                <tr><td>Pool waiters</td><td>${p.waiters}</td></tr>
                <tr><td>Acquisitions</td><td>${p.acquisitions}</td></tr>
                <tr><td>Acquire timeouts</td><td>${p.timeouts}</td></tr>
            </table>`;
    }
}
customElements.define('qwc-irods-card', QwcIrodsCard);

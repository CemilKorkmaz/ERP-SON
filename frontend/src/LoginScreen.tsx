import { FormEvent, useState } from 'react';
import { Factory, LockKeyhole, Mail, ShieldCheck } from 'lucide-react';
import { supabase } from './supabase';
import './login.css';

export function LoginScreen() {
  const [email,setEmail]=useState(''); const [password,setPassword]=useState('');
  const [code,setCode]=useState(''); const [newPassword,setNewPassword]=useState('');
  const [busy,setBusy]=useState(false); const [message,setMessage]=useState(''); const [error,setError]=useState(''); const [forgotMode,setForgotMode]=useState(false);
  const [factor,setFactor]=useState<{factorId:string;challengeId:string}|null>(null);
  const resetMode=location.pathname==='/reset-password';
  async function submit(e:FormEvent){e.preventDefault();setBusy(true);setError('');setMessage('');
    try{
      if(!supabase) throw new Error('Bulut kimlik doğrulaması yapılandırılmamış. VITE_SUPABASE_URL ve VITE_SUPABASE_PUBLISHABLE_KEY gereklidir.');
      if(resetMode){const {error}=await supabase.auth.updateUser({password:newPassword});if(error)throw error;setMessage('Parola güncellendi. Giriş yapabilirsiniz.');history.replaceState({},'', '/');return;}
      if(factor){const {error}=await supabase.auth.mfa.verify({...factor,code});if(error)throw error;return;}
      if(forgotMode){const {error}=await supabase.auth.resetPasswordForEmail(email,{redirectTo:`${location.origin}/reset-password`});if(error)throw error;setMessage('Hesabınız varsa parola yenileme bağlantısı e-posta adresinize gönderildi.');return;}
      const {error}=await supabase.auth.signInWithPassword({email,password});if(error)throw error;
      const assurance=await supabase.auth.mfa.getAuthenticatorAssuranceLevel();
      if(assurance.data?.nextLevel==='aal2'&&assurance.data.currentLevel!=='aal2'){
        const factors=await supabase.auth.mfa.listFactors();const totp=factors.data?.totp?.[0];if(!totp)throw new Error('MFA gerekli ancak kayıtlı TOTP faktörü bulunamadı.');
        const challenge=await supabase.auth.mfa.challenge({factorId:totp.id});if(challenge.error)throw challenge.error;
        setFactor({factorId:totp.id,challengeId:challenge.data.id});return;
      }
    }catch(ex){setError(ex instanceof Error?ex.message:'Kimlik doğrulama başarısız.');}
    finally{setBusy(false);}
  }
  if(!supabase)return <main className="login-page"><section className="login-card"><div className="login-brand"><Factory/><b>FORGE<span>OS</span></b></div><h1>Bulut bağlantısı yapılandırılmamış</h1><p>Cloud Auth için yalnızca frontend publishable ayarları gerekir. Gizli anahtarları frontend ortamına eklemeyin.</p><code>VITE_SUPABASE_URL<br/>VITE_SUPABASE_PUBLISHABLE_KEY<br/>VITE_APP_ENV=cloud</code></section></main>;
  return <main className="login-page"><section className="login-card"><div className="login-brand"><span className="login-mark"><Factory/></span><b>FORGE<span>OS</span></b></div><div className="login-kicker">ENDÜSTRİYEL OPERASYON PLATFORMU</div><h1>{factor?'İki aşamalı doğrulama':resetMode?'Yeni parola belirle':'Hesabınıza giriş yapın'}</h1><p>{factor?'Authenticator uygulamanızdaki tek kullanımlık kodu girin.':resetMode?'Hesabınız için yeni bir parola seçin.':'Organizasyon yöneticinizin davetiyle oluşturulan hesabı kullanın.'}</p>
  {error&&<div className="login-error" role="alert">{error}</div>}{message&&<div className="login-message" role="status">{message}</div>}
  <form onSubmit={submit}>{resetMode?<label>Yeni parola<div className="login-input"><LockKeyhole/><input type="password" minLength={10} required value={newPassword} onChange={e=>setNewPassword(e.target.value)} autoComplete="new-password"/></div></label>:factor?<label>Doğrulama kodu<div className="login-input"><ShieldCheck/><input autoFocus required inputMode="numeric" value={code} onChange={e=>setCode(e.target.value)} autoComplete="one-time-code"/></div></label>:<><label>E-posta adresi<div className="login-input"><Mail/><input type="email" required value={email} onChange={e=>setEmail(e.target.value)} autoComplete="username"/></div></label>{forgotMode?null:<label>Parola<div className="login-input"><LockKeyhole/><input type="password" required value={password} onChange={e=>setPassword(e.target.value)} autoComplete="current-password"/></div></label>}</>}
  {!factor&&!resetMode&&<div className="login-links"><button type="button" onClick={()=>{setForgotMode(true);setPassword('');setMessage('Parola yenileme e-postası istemek için e-posta adresinizi girin.')}}>Parolamı unuttum</button></div>}
  <button className="login-submit" disabled={busy}>{busy?'İşleniyor...':factor?'Kodu doğrula':resetMode?'Parolayı güncelle':forgotMode?'Parola yenileme bağlantısı gönder':'Giriş yap'}</button></form>
  <div className="login-security"><ShieldCheck size={15}/> Hesaplar yönetici davetiyle açılır. Açık kayıt kapalıdır.</div><div className="login-foot">ForgeOS · Güvenli, salt okunur makine izleme</div></section></main>;
}

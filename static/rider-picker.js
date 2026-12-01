(() => {
  'use strict';
  function init() {
    const selects = [...document.querySelectorAll('select[data-rider-picker]')];
    if (!selects.length || !window.HTMLDialogElement ||
        typeof HTMLDialogElement.prototype.showModal !== 'function') return;
    const el = (tag, cls, value) => {
      const n = document.createElement(tag);
      if (cls) n.className = cls;
      if (value !== undefined) n.textContent = value;
      return n;
    };
    const dialog = el('dialog','rp-dialog');
    dialog.setAttribute('aria-labelledby','rp-heading');
    const header = el('div','rp-header');
    const headText = el('div');
    const heading = el('h2','','Choisir un pilote');
    heading.id = 'rp-heading';
    const subtitle = el('small','','');
    headText.append(heading,subtitle);
    const close = el('button','rp-close','×');
    close.type = 'button';
    close.setAttribute('aria-label','Fermer la liste');
    header.append(headText,close);
    const list = el('div','rp-list');
    dialog.append(header,list);
    document.body.append(dialog);
    let current = null, origin = null;
    const format = (option, detailed = false) => {
      const content = el('span','rp-content');
      if (!option || !option.value) {
        content.append(el('span','rp-name','Choisir un pilote'));
        return content;
      }
      const m = option.value.match(/^#(\d+)\s+(.*)$/);
      const color = option.dataset.active === '0' ? 'rp-paused' : 'rp-active';
      if (m) content.append(el('span','rp-num '+color,'#'+m[1]));
      const name = el('span','rp-name '+color,m ? m[2] : option.textContent);
      if (option.dataset.rookie === '1') name.append(el('span','rp-rookie','ROOKIE'));
      if (detailed && option.dataset.country) name.append(el('small','rp-country',option.dataset.country));
      if (detailed && option.dataset.active === '0') name.append(el('small','rp-country','Suspendu'));
      content.append(name);
      if (option.dataset.flag) {
        const flag = el('span','rp-flag',option.dataset.flag);
        flag.title = option.dataset.country || '';
        flag.setAttribute('aria-label',option.dataset.country || 'Nationalité');
        content.append(flag);
      }
      return content;
    };
    const sortedOptions = select => [...select.options].sort((a,b) => {
      if (!a.value || !b.value) return a.value ? 1 : b.value ? -1 : 0;
      const number = o => Number((o.value.match(/^#(\d+)/)||[])[1] || 9999);
      return number(a)-number(b) || a.value.localeCompare(b.value,'fr');
    });
    function fieldName(select) {
      const label = select.labels?.[0] || (select.previousElementSibling?.tagName === 'LABEL' ? select.previousElementSibling : null);
      return label?.textContent.trim() || 'Choisir un pilote';
    }
    function render() {
      if (!current) return;
      heading.textContent = fieldName(current);
      const options = sortedOptions(current);
      subtitle.textContent = options.filter(o=>o.value&&!o.disabled).length + ' pilotes disponibles';
      list.replaceChildren();
      options.forEach(option => {
        if (option.hidden) return;
        const btn = el('button','rp-choice');
        btn.type = 'button';
        btn.disabled = option.disabled || !!option.closest('optgroup[disabled]');
        const selected = option === current.selectedOptions[0];
        btn.setAttribute('aria-pressed',String(selected));
        btn.append(format(option,true));
        btn.append(el('span','rp-check',selected?'✓':btn.disabled?'Déjà choisi':''));
        btn.addEventListener('click',() => {
          if (!current || current.matches(':disabled') || option.disabled) return;
          current.value = option.value;
          current.dispatchEvent(new Event('input',{bubbles:true}));
          current.dispatchEvent(new Event('change',{bubbles:true}));
          dialog.close();
        });
        list.append(btn);
      });
    }
    close.addEventListener('click',()=>dialog.close());
    dialog.addEventListener('click',e=>{if(e.target===dialog){const b=dialog.getBoundingClientRect();if(e.clientX<b.left||e.clientX>b.right||e.clientY<b.top||e.clientY>b.bottom)dialog.close();}});
    dialog.addEventListener('close',()=>{current=null;origin?.setAttribute('aria-expanded','false');origin?.focus();origin=null;});
    selects.forEach(select=>{
      const trigger = el('button','rp-trigger');
      trigger.type='button';
      trigger.setAttribute('aria-haspopup','dialog');
      trigger.setAttribute('aria-expanded','false');
      function sync(){
        trigger.disabled=select.matches(':disabled');
        trigger.replaceChildren(format(select.selectedOptions[0]),el('span','rp-chevron','⌄'));
        trigger.setAttribute('aria-label',fieldName(select)+' : '+(select.value||'Choisir un pilote'));
      }
      trigger.addEventListener('click',()=>{
        if(select.matches(':disabled'))return;
        current=select;origin=trigger;render();
        dialog.showModal();
        trigger.setAttribute('aria-expanded','true');
        const chosen=list.querySelector('[aria-pressed="true"]:not(:disabled)')||list.querySelector('button:not(:disabled)');
        if(chosen){chosen.focus({preventScroll:true});chosen.scrollIntoView({block:'nearest'});}
      });
      select.addEventListener('change',sync);
      select.addEventListener('input',sync);
      select.addEventListener('invalid',()=>{trigger.focus();});
      if(select.id) select.labels?.forEach(label=>label.addEventListener('click',event=>{if(event.target===label){event.preventDefault();trigger.focus();}}));
      select.form?.addEventListener('reset',()=>setTimeout(sync,0));
      new MutationObserver(sync).observe(select,{attributes:true,attributeFilter:['disabled'],subtree:true,childList:true});
      const fieldset=select.closest('fieldset');
      if(fieldset)new MutationObserver(sync).observe(fieldset,{attributes:true,attributeFilter:['disabled']});
      select.after(trigger);
      select.classList.add('rp-enhanced');
      select.tabIndex=-1;
      select.setAttribute('aria-hidden','true');
      sync();
    });
  }
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',init,{once:true});else init();
})();
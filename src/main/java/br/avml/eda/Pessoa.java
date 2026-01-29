package br.avml.eda;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "pessoa")
public class Pessoa {
    @Id
    private String documento;
    private String nome;

    public Pessoa() {}
    public Pessoa(String documento, String nome) {
        this.documento = documento;
        this.nome = nome;
    }
    public String getDocumento() { return documento; }
    public void setDocumento(String documento) { this.documento = documento; }
    public String getNome() { return nome; }
    public void setNome(String nome) { this.nome = nome; }
}
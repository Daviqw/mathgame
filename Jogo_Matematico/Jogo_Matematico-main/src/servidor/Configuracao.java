package servidor;

public final class Configuracao {

    public static final int PORTA_PADRAO = comunicacao.InterfaceServidorJogo.PORTA_PADRAO;
    public static final String NOME_SERVICO = comunicacao.InterfaceServidorJogo.NOME_SERVICO;
    public static final int TOTAL_RODADAS = 10;
    public static final int PAUSA_ENTRE_RODADAS_MS = 1500;
    public static final int JOGADORES_POR_PARTIDA = 2;

    private Configuracao() {
    }
}
